package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"grpc-interceptor/interceptor"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ExampleService struct{}

func (s *ExampleService) UnaryCall(ctx context.Context, req *UnaryRequest) (*UnaryResponse, error) {
	if req.SimulateError {
		return nil, status.Errorf(codes.Internal, "simulated error")
	}
	return &UnaryResponse{Message: fmt.Sprintf("Hello, %s!", req.Message)}, nil
}

type UnaryRequest struct {
	Message       string
	SimulateError bool
}

type UnaryResponse struct {
	Message string
}

var (
	useDistributed = flag.Bool("distributed", false, "Use distributed rate limiter with Redis")
	redisAddr      = flag.String("redis-addr", "localhost:6379", "Redis address")
	redisDB        = flag.Int("redis-db", 0, "Redis DB number")
	redisPrefix    = flag.String("redis-prefix", "grpc", "Redis key prefix")
	useEtcd        = flag.Bool("etcd", false, "Use etcd for dynamic configuration")
	etcdEndpoints  = flag.String("etcd-endpoints", "localhost:2379", "Comma-separated etcd endpoints")
	etcdConfigKey  = flag.String("etcd-config-key", "/grpc/interceptor/config", "etcd config key")
)

type configurable interface {
	OnConfigChange(oldCfg, newCfg *interceptor.DynamicConfig)
}

func main() {
	flag.Parse()

	rateLimitConfig := interceptor.RateLimitConfig{
		DefaultCapacity:   5,
		DefaultRefillRate: 1 * time.Second,
		DefaultRefillAmt:  5,
		MethodOverrides: map[string]interceptor.RateLimitMethodConfig{
			"/example.ExampleService/UnaryCall": {
				Capacity:   3,
				RefillRate: 1 * time.Second,
				RefillAmt:  3,
			},
		},
	}

	var rateLimiter grpc.UnaryServerInterceptor
	var rateLimiterImpl configurable
	var closers []func() error

	if *useDistributed {
		drl, err := interceptor.NewDistributedRateLimiter(interceptor.DistributedRateLimiterConfig{
			RedisAddr:       *redisAddr,
			RedisDB:         *redisDB,
			KeyPrefix:       *redisPrefix,
			RateLimitConfig: rateLimitConfig,
			LocalFallback:   true,
		})
		if err != nil {
			log.Printf("Warning: Failed to create distributed rate limiter: %v, falling back to local", err)
			rl := interceptor.NewRateLimiter(rateLimitConfig)
			rateLimiter = rl.UnaryServerInterceptor()
			rateLimiterImpl = rl
		} else {
			log.Println("Using distributed rate limiter with Redis")
			rateLimiter = drl.UnaryServerInterceptor()
			rateLimiterImpl = drl
			closers = append(closers, drl.Close)
		}
	} else {
		log.Println("Using local rate limiter")
		rl := interceptor.NewRateLimiter(rateLimitConfig)
		rateLimiter = rl.UnaryServerInterceptor()
		rateLimiterImpl = rl
	}

	circuitBreaker := interceptor.NewCircuitBreaker(interceptor.CircuitBreakerConfig{
		ErrorThreshold:      0.5,
		MinRequests:         5,
		WindowSize:          10,
		OpenTimeout:         10 * time.Second,
		HalfOpenMaxRequests: 3,
	})

	if *useEtcd {
		log.Printf("Using etcd for dynamic configuration, endpoints: %s", *etcdEndpoints)

		cm, err := interceptor.NewConfigManager(interceptor.ConfigManagerOptions{
			EtcdEndpoints: []string{*etcdEndpoints},
			ConfigKey:     *etcdConfigKey,
			DialTimeout:   5 * time.Second,
		})
		if err != nil {
			log.Printf("Warning: Failed to connect to etcd: %v, dynamic config disabled", err)
		} else {
			cm.AddListener(rateLimiterImpl.OnConfigChange)
			cm.AddListener(circuitBreaker.OnConfigChange)
			closers = append(closers, cm.Close)
			log.Println("Dynamic configuration enabled via etcd")
		}
	}

	server := grpc.NewServer(
		grpc.UnaryInterceptor(chainUnaryInterceptors(
			rateLimiter,
			circuitBreaker.UnaryServerInterceptor(),
		)),
	)

	RegisterExampleServiceServer(server, &ExampleService{})

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Shutting down gracefully...")
		server.GracefulStop()
		for _, closeFn := range closers {
			if err := closeFn(); err != nil {
				log.Printf("Error closing: %v", err)
			}
		}
		os.Exit(0)
	}()

	log.Println("Server starting on :50051")
	log.Println("Rate limiter: 3 requests per second for UnaryCall")
	log.Println("Circuit breaker: opens at 50% error rate, 10s timeout")
	if *useEtcd {
		log.Println("Dynamic config: enabled via etcd, update config without restart")
	}

	if err := server.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}

func chainUnaryInterceptors(interceptors ...grpc.UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		currentHandler := handler
		for i := len(interceptors) - 1; i >= 0; i-- {
			ic := interceptors[i]
			next := currentHandler
			currentHandler = func(currentCtx context.Context, currentReq interface{}) (interface{}, error) {
				return ic(currentCtx, currentReq, info, next)
			}
		}
		return currentHandler(ctx, req)
	}
}

type ExampleServiceServer interface {
	UnaryCall(context.Context, *UnaryRequest) (*UnaryResponse, error)
}

func RegisterExampleServiceServer(s *grpc.Server, srv ExampleServiceServer) {
	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: "example.ExampleService",
		HandlerType: (*ExampleServiceServer)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "UnaryCall",
				Handler: func(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
					in := new(UnaryRequest)
					if err := dec(in); err != nil {
						return nil, err
					}
					if interceptor == nil {
						return srv.(ExampleServiceServer).UnaryCall(ctx, in)
					}
					info := &grpc.UnaryServerInfo{
						Server:     srv,
						FullMethod: "/example.ExampleService/UnaryCall",
					}
					handler := func(ctx context.Context, req interface{}) (interface{}, error) {
						return srv.(ExampleServiceServer).UnaryCall(ctx, req.(*UnaryRequest))
					}
					return interceptor(ctx, in, info, handler)
				},
			},
		},
		Streams:  []grpc.StreamDesc{},
		Metadata: "example.proto",
	}, srv)
}
