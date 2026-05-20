package interceptor

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const tokenBucketLuaScript = `
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refillRate = tonumber(ARGV[2])
local refillAmount = tonumber(ARGV[3])
local now = tonumber(ARGV[4])
local requested = tonumber(ARGV[5])

local bucket = redis.call('HMGET', key, 'tokens', 'lastRefill')
local tokens = tonumber(bucket[1])
local lastRefill = tonumber(bucket[2])

if tokens == nil then
    tokens = capacity
    lastRefill = now
end

local elapsed = now - lastRefill
if elapsed >= refillRate then
    local refillCount = math.floor(elapsed / refillRate)
    tokens = tokens + refillCount * refillAmount
    if tokens > capacity then
        tokens = capacity
    end
    lastRefill = lastRefill + refillCount * refillRate
end

local allowed = 0
if tokens >= requested then
    tokens = tokens - requested
    allowed = 1
end

redis.call('HMSET', key, 'tokens', tokens, 'lastRefill', lastRefill)
redis.call('EXPIRE', key, math.ceil(refillRate * 2 / 1000))

return allowed
`

type DistributedRateLimiter struct {
	client         *redis.Client
	script         *redis.Script
	config         RateLimitConfig
	configMu       sync.RWMutex
	keyPrefix      string
	localBuckets   map[string]*TokenBucket
	localFallback  bool
	mu             sync.RWMutex
}

type DistributedRateLimiterConfig struct {
	RedisAddr      string
	RedisPassword  string
	RedisDB        int
	KeyPrefix      string
	RateLimitConfig RateLimitConfig
	LocalFallback  bool
}

func NewDistributedRateLimiter(config DistributedRateLimiterConfig) (*DistributedRateLimiter, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     config.RedisAddr,
		Password: config.RedisPassword,
		DB:       config.RedisDB,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		if config.LocalFallback {
			return &DistributedRateLimiter{
				client:        client,
				script:        redis.NewScript(tokenBucketLuaScript),
				config:        config.RateLimitConfig,
				keyPrefix:     config.KeyPrefix,
				localBuckets:  make(map[string]*TokenBucket),
				localFallback: true,
			}, nil
		}
		return nil, fmt.Errorf("failed to connect to redis: %w", err)
	}

	return &DistributedRateLimiter{
		client:        client,
		script:        redis.NewScript(tokenBucketLuaScript),
		config:        config.RateLimitConfig,
		keyPrefix:     config.KeyPrefix,
		localBuckets:  make(map[string]*TokenBucket),
		localFallback: config.LocalFallback,
	}, nil
}

func (drl *DistributedRateLimiter) getKey(method string) string {
	if drl.keyPrefix != "" {
		return fmt.Sprintf("%s:%s", drl.keyPrefix, method)
	}
	return fmt.Sprintf("ratelimit:%s", method)
}

func (drl *DistributedRateLimiter) getMethodConfig(method string) (int64, time.Duration, int64) {
	drl.configMu.RLock()
	defer drl.configMu.RUnlock()

	cfg, hasOverride := drl.config.MethodOverrides[method]
	if hasOverride {
		return cfg.Capacity, cfg.RefillRate, cfg.RefillAmt
	}
	return drl.config.DefaultCapacity, drl.config.DefaultRefillRate, drl.config.DefaultRefillAmt
}

func (drl *DistributedRateLimiter) UpdateConfig(config RateLimitConfig) {
	drl.configMu.Lock()
	drl.config = config
	drl.configMu.Unlock()

	drl.mu.Lock()
	drl.localBuckets = make(map[string]*TokenBucket)
	drl.mu.Unlock()
}

func (drl *DistributedRateLimiter) OnConfigChange(oldCfg, newCfg *DynamicConfig) {
	if newCfg.RateLimit != nil {
		drl.UpdateConfig(newCfg.RateLimit.ToRateLimitConfig())
	}
}

func (drl *DistributedRateLimiter) getLocalBucket(method string) *TokenBucket {
	drl.mu.RLock()
	bucket, exists := drl.localBuckets[method]
	drl.mu.RUnlock()

	if exists {
		return bucket
	}

	drl.mu.Lock()
	defer drl.mu.Unlock()

	bucket, exists = drl.localBuckets[method]
	if exists {
		return bucket
	}

	capacity, refillRate, refillAmt := drl.getMethodConfig(method)
	bucket = NewTokenBucket(capacity, refillRate, refillAmt)
	drl.localBuckets[method] = bucket
	return bucket
}

func (drl *DistributedRateLimiter) Allow(ctx context.Context, method string) (bool, error) {
	key := drl.getKey(method)
	capacity, refillRate, refillAmt := drl.getMethodConfig(method)

	now := time.Now().UnixMilli()

	result, err := drl.script.Run(ctx, drl.client, []string{key},
		capacity,
		refillRate.Milliseconds(),
		refillAmt,
		now,
		1,
	).Int()

	if err != nil {
		if drl.localFallback {
			return drl.getLocalBucket(method).Take(), nil
		}
		return false, err
	}

	return result == 1, nil
}

func (drl *DistributedRateLimiter) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		allowed, err := drl.Allow(ctx, info.FullMethod)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "rate limiter error: %v", err)
		}
		if !allowed {
			return nil, status.Errorf(codes.ResourceExhausted, "rate limit exceeded for method %s", info.FullMethod)
		}
		return handler(ctx, req)
	}
}

func (drl *DistributedRateLimiter) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		allowed, err := drl.Allow(ss.Context(), info.FullMethod)
		if err != nil {
			return status.Errorf(codes.Internal, "rate limiter error: %v", err)
		}
		if !allowed {
			return status.Errorf(codes.ResourceExhausted, "rate limit exceeded for method %s", info.FullMethod)
		}
		return handler(srv, ss)
	}
}

func (drl *DistributedRateLimiter) Close() error {
	if drl.client != nil {
		return drl.client.Close()
	}
	return nil
}
