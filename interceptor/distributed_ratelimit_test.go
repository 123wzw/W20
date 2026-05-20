package interceptor

import (
	"context"
	"testing"
	"time"
)

func TestDistributedRateLimiterLocalFallback(t *testing.T) {
	drl, err := NewDistributedRateLimiter(DistributedRateLimiterConfig{
		RedisAddr:      "nonexistent:6379",
		RedisDB:        0,
		KeyPrefix:      "test",
		LocalFallback:  true,
		RateLimitConfig: RateLimitConfig{
			DefaultCapacity:   3,
			DefaultRefillRate: 1 * time.Hour,
			DefaultRefillAmt:  1,
		},
	})
	if err != nil {
		t.Fatalf("Expected distributed rate limiter with fallback to be created, got error: %v", err)
	}

	ctx := context.Background()
	method := "/test/Method"

	for i := 0; i < 3; i++ {
		allowed, err := drl.Allow(ctx, method)
		if err != nil {
			t.Errorf("Request %d: unexpected error: %v", i+1, err)
		}
		if !allowed {
			t.Errorf("Request %d: expected to be allowed", i+1)
		}
	}

	allowed, err := drl.Allow(ctx, method)
	if err != nil {
		t.Errorf("Request 4: unexpected error: %v", err)
	}
	if allowed {
		t.Error("Request 4: expected to be rate limited")
	}
}

func TestDistributedRateLimiterNoFallback(t *testing.T) {
	_, err := NewDistributedRateLimiter(DistributedRateLimiterConfig{
		RedisAddr:      "nonexistent:6379",
		RedisDB:        0,
		KeyPrefix:      "test",
		LocalFallback:  false,
		RateLimitConfig: RateLimitConfig{
			DefaultCapacity:   3,
			DefaultRefillRate: 1 * time.Hour,
			DefaultRefillAmt:  1,
		},
	})
	if err == nil {
		t.Fatal("Expected error when Redis is unavailable and fallback is disabled")
	}
}

func TestDistributedRateLimiterGetKey(t *testing.T) {
	drl := &DistributedRateLimiter{
		keyPrefix: "myapp",
		config: RateLimitConfig{
			DefaultCapacity:   10,
			DefaultRefillRate: 1 * time.Second,
			DefaultRefillAmt:  5,
		},
	}

	key := drl.getKey("/test/Method")
	expected := "myapp:/test/Method"
	if key != expected {
		t.Errorf("Expected key %s, got %s", expected, key)
	}

	drlNoPrefix := &DistributedRateLimiter{
		config: RateLimitConfig{
			DefaultCapacity:   10,
			DefaultRefillRate: 1 * time.Second,
			DefaultRefillAmt:  5,
		},
	}

	key = drlNoPrefix.getKey("/test/Method")
	expected = "ratelimit:/test/Method"
	if key != expected {
		t.Errorf("Expected key %s, got %s", expected, key)
	}
}

func TestDistributedRateLimiterGetMethodConfig(t *testing.T) {
	drl := &DistributedRateLimiter{
		config: RateLimitConfig{
			DefaultCapacity:   10,
			DefaultRefillRate: 1 * time.Second,
			DefaultRefillAmt:  5,
			MethodOverrides: map[string]RateLimitMethodConfig{
				"/test/Special": {
					Capacity:   3,
					RefillRate: 100 * time.Millisecond,
					RefillAmt:  1,
				},
			},
		},
	}

	capacity, refillRate, refillAmt := drl.getMethodConfig("/test/Default")
	if capacity != 10 || refillRate != 1*time.Second || refillAmt != 5 {
		t.Errorf("Expected default config, got capacity=%d, refillRate=%v, refillAmt=%d", capacity, refillRate, refillAmt)
	}

	capacity, refillRate, refillAmt = drl.getMethodConfig("/test/Special")
	if capacity != 3 || refillRate != 100*time.Millisecond || refillAmt != 1 {
		t.Errorf("Expected override config, got capacity=%d, refillRate=%v, refillAmt=%d", capacity, refillRate, refillAmt)
	}
}

func TestDistributedRateLimiterGetLocalBucket(t *testing.T) {
	drl := &DistributedRateLimiter{
		localBuckets: make(map[string]*TokenBucket),
		config: RateLimitConfig{
			DefaultCapacity:   5,
			DefaultRefillRate: 1 * time.Hour,
			DefaultRefillAmt:  1,
		},
	}

	bucket1 := drl.getLocalBucket("/test/Method1")
	bucket2 := drl.getLocalBucket("/test/Method1")

	if bucket1 != bucket2 {
		t.Error("Expected same bucket for same method")
	}

	bucket3 := drl.getLocalBucket("/test/Method2")
	if bucket1 == bucket3 {
		t.Error("Expected different bucket for different method")
	}

	for i := 0; i < 5; i++ {
		if !bucket1.Take() {
			t.Errorf("Expected Take %d to succeed", i+1)
		}
	}

	if bucket1.Take() {
		t.Error("Expected Take to fail after bucket is empty")
	}
}

func TestLuaScriptSyntax(t *testing.T) {
	script := tokenBucketLuaScript
	if len(script) == 0 {
		t.Fatal("Lua script is empty")
	}

	requiredTokens := []string{"KEYS[1]", "ARGV[1]", "redis.call", "return"}
	for _, token := range requiredTokens {
		found := false
		for i := 0; i <= len(script)-len(token); i++ {
			if script[i:i+len(token)] == token {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("Lua script missing expected token: %s", token)
		}
	}
}
