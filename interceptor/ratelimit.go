package interceptor

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type TokenBucket struct {
	capacity     int64
	tokens       int64
	refillRate   time.Duration
	refillAmount int64
	mu           sync.Mutex
	lastRefill   time.Time
}

func NewTokenBucket(capacity int64, refillRate time.Duration, refillAmount int64) *TokenBucket {
	return &TokenBucket{
		capacity:     capacity,
		tokens:       capacity,
		refillRate:   refillRate,
		refillAmount: refillAmount,
		lastRefill:   time.Now(),
	}
}

func (tb *TokenBucket) Take() bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(tb.lastRefill)

	if elapsed >= tb.refillRate {
		refillCount := int64(elapsed / tb.refillRate)
		tb.tokens += refillCount * tb.refillAmount
		if tb.tokens > tb.capacity {
			tb.tokens = tb.capacity
		}
		tb.lastRefill = now
	}

	if tb.tokens > 0 {
		tb.tokens--
		return true
	}
	return false
}

type RateLimiter struct {
	buckets   map[string]*TokenBucket
	mu        sync.RWMutex
	config    RateLimitConfig
	configMu  sync.RWMutex
}

type RateLimitConfig struct {
	DefaultCapacity   int64
	DefaultRefillRate time.Duration
	DefaultRefillAmt  int64
	MethodOverrides   map[string]RateLimitMethodConfig
}

type RateLimitMethodConfig struct {
	Capacity   int64
	RefillRate time.Duration
	RefillAmt  int64
}

func NewRateLimiter(config RateLimitConfig) *RateLimiter {
	return &RateLimiter{
		buckets: make(map[string]*TokenBucket),
		config:  config,
	}
}

func (rl *RateLimiter) getBucket(method string) *TokenBucket {
	rl.mu.RLock()
	bucket, exists := rl.buckets[method]
	rl.mu.RUnlock()

	if exists {
		return bucket
	}

	rl.mu.Lock()
	defer rl.mu.Unlock()

	bucket, exists = rl.buckets[method]
	if exists {
		return bucket
	}

	rl.configMu.RLock()
	cfg, hasOverride := rl.config.MethodOverrides[method]
	if hasOverride {
		bucket = NewTokenBucket(cfg.Capacity, cfg.RefillRate, cfg.RefillAmt)
	} else {
		bucket = NewTokenBucket(rl.config.DefaultCapacity, rl.config.DefaultRefillRate, rl.config.DefaultRefillAmt)
	}
	rl.configMu.RUnlock()

	rl.buckets[method] = bucket
	return bucket
}

func (rl *RateLimiter) UpdateConfig(config RateLimitConfig) {
	rl.configMu.Lock()
	rl.config = config
	rl.configMu.Unlock()

	rl.mu.Lock()
	rl.buckets = make(map[string]*TokenBucket)
	rl.mu.Unlock()
}

func (rl *RateLimiter) OnConfigChange(oldCfg, newCfg *DynamicConfig) {
	if newCfg.RateLimit != nil {
		rl.UpdateConfig(newCfg.RateLimit.ToRateLimitConfig())
	}
}

func (rl *RateLimiter) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		bucket := rl.getBucket(info.FullMethod)
		if !bucket.Take() {
			return nil, status.Errorf(codes.ResourceExhausted, "rate limit exceeded for method %s", info.FullMethod)
		}
		return handler(ctx, req)
	}
}

func (rl *RateLimiter) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		bucket := rl.getBucket(info.FullMethod)
		if !bucket.Take() {
			return status.Errorf(codes.ResourceExhausted, "rate limit exceeded for method %s", info.FullMethod)
		}
		return handler(srv, ss)
	}
}
