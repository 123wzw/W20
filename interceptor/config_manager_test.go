package interceptor

import (
	"testing"
	"time"
)

func TestParseDuration(t *testing.T) {
	tests := []struct {
		input     string
		defaultVal time.Duration
		expected  time.Duration
	}{
		{"1s", 5 * time.Second, 1 * time.Second},
		{"500ms", 1 * time.Second, 500 * time.Millisecond},
		{"", 10 * time.Second, 10 * time.Second},
		{"invalid", 5 * time.Second, 5 * time.Second},
		{"2m", 1 * time.Minute, 2 * time.Minute},
	}

	for _, tt := range tests {
		result := ParseDuration(tt.input, tt.defaultVal)
		if result != tt.expected {
			t.Errorf("ParseDuration(%q, %v) = %v, expected %v", tt.input, tt.defaultVal, result, tt.expected)
		}
	}
}

func TestRateLimitDynamicConfigToRateLimitConfig(t *testing.T) {
	dynamicCfg := &RateLimitDynamicConfig{
		DefaultCapacity:   100,
		DefaultRefillRate: "500ms",
		DefaultRefillAmt:  10,
		MethodOverrides: map[string]RateLimitMethodDynamicConfig{
			"/test/Method": {
				Capacity:   50,
				RefillRate: "1s",
				RefillAmt:  5,
			},
		},
	}

	cfg := dynamicCfg.ToRateLimitConfig()

	if cfg.DefaultCapacity != 100 {
		t.Errorf("Expected DefaultCapacity 100, got %d", cfg.DefaultCapacity)
	}
	if cfg.DefaultRefillRate != 500*time.Millisecond {
		t.Errorf("Expected DefaultRefillRate 500ms, got %v", cfg.DefaultRefillRate)
	}
	if cfg.DefaultRefillAmt != 10 {
		t.Errorf("Expected DefaultRefillAmt 10, got %d", cfg.DefaultRefillAmt)
	}

	methodCfg, exists := cfg.MethodOverrides["/test/Method"]
	if !exists {
		t.Fatal("Expected method override to exist")
	}
	if methodCfg.Capacity != 50 {
		t.Errorf("Expected method Capacity 50, got %d", methodCfg.Capacity)
	}
	if methodCfg.RefillRate != 1*time.Second {
		t.Errorf("Expected method RefillRate 1s, got %v", methodCfg.RefillRate)
	}
	if methodCfg.RefillAmt != 5 {
		t.Errorf("Expected method RefillAmt 5, got %d", methodCfg.RefillAmt)
	}
}

func TestRateLimitDynamicConfigDefaults(t *testing.T) {
	dynamicCfg := &RateLimitDynamicConfig{}
	cfg := dynamicCfg.ToRateLimitConfig()

	if cfg.DefaultCapacity != 10 {
		t.Errorf("Expected default DefaultCapacity 10, got %d", cfg.DefaultCapacity)
	}
	if cfg.DefaultRefillRate != 1*time.Second {
		t.Errorf("Expected default DefaultRefillRate 1s, got %v", cfg.DefaultRefillRate)
	}
	if cfg.DefaultRefillAmt != 10 {
		t.Errorf("Expected default DefaultRefillAmt 10, got %d", cfg.DefaultRefillAmt)
	}
}

func TestCircuitBreakerDynamicConfigToCircuitBreakerConfig(t *testing.T) {
	dynamicCfg := &CircuitBreakerDynamicConfig{
		ErrorThreshold:      0.7,
		MinRequests:         20,
		WindowSize:          30,
		OpenTimeout:         "1m",
		HalfOpenMaxRequests: 10,
	}

	cfg := dynamicCfg.ToCircuitBreakerConfig()

	if cfg.ErrorThreshold != 0.7 {
		t.Errorf("Expected ErrorThreshold 0.7, got %f", cfg.ErrorThreshold)
	}
	if cfg.MinRequests != 20 {
		t.Errorf("Expected MinRequests 20, got %d", cfg.MinRequests)
	}
	if cfg.WindowSize != 30 {
		t.Errorf("Expected WindowSize 30, got %d", cfg.WindowSize)
	}
	if cfg.OpenTimeout != 1*time.Minute {
		t.Errorf("Expected OpenTimeout 1m, got %v", cfg.OpenTimeout)
	}
	if cfg.HalfOpenMaxRequests != 10 {
		t.Errorf("Expected HalfOpenMaxRequests 10, got %d", cfg.HalfOpenMaxRequests)
	}
}

func TestCircuitBreakerDynamicConfigDefaults(t *testing.T) {
	dynamicCfg := &CircuitBreakerDynamicConfig{}
	cfg := dynamicCfg.ToCircuitBreakerConfig()

	if cfg.ErrorThreshold != 0.5 {
		t.Errorf("Expected default ErrorThreshold 0.5, got %f", cfg.ErrorThreshold)
	}
	if cfg.MinRequests != 10 {
		t.Errorf("Expected default MinRequests 10, got %d", cfg.MinRequests)
	}
	if cfg.WindowSize != 20 {
		t.Errorf("Expected default WindowSize 20, got %d", cfg.WindowSize)
	}
	if cfg.OpenTimeout != 30*time.Second {
		t.Errorf("Expected default OpenTimeout 30s, got %v", cfg.OpenTimeout)
	}
	if cfg.HalfOpenMaxRequests != 5 {
		t.Errorf("Expected default HalfOpenMaxRequests 5, got %d", cfg.HalfOpenMaxRequests)
	}
}

func TestRateLimiterUpdateConfig(t *testing.T) {
	rl := NewRateLimiter(RateLimitConfig{
		DefaultCapacity:   5,
		DefaultRefillRate: 1 * time.Hour,
		DefaultRefillAmt:  1,
	})

	method := "/test/Method"

	for i := 0; i < 5; i++ {
		bucket := rl.getBucket(method)
		if !bucket.Take() {
			t.Errorf("Expected Take %d to succeed before config change", i+1)
		}
	}

	bucket := rl.getBucket(method)
	if bucket.Take() {
		t.Error("Expected Take to fail after bucket is empty")
	}

	rl.UpdateConfig(RateLimitConfig{
		DefaultCapacity:   10,
		DefaultRefillRate: 1 * time.Hour,
		DefaultRefillAmt:  1,
	})

	bucket = rl.getBucket(method)
	for i := 0; i < 10; i++ {
		if !bucket.Take() {
			t.Errorf("Expected Take %d to succeed after config change", i+1)
		}
	}

	if bucket.Take() {
		t.Error("Expected Take to fail after new bucket is empty")
	}
}

func TestRateLimiterOnConfigChange(t *testing.T) {
	rl := NewRateLimiter(RateLimitConfig{
		DefaultCapacity:   5,
		DefaultRefillRate: 1 * time.Hour,
		DefaultRefillAmt:  1,
	})

	method := "/test/Method"

	for i := 0; i < 5; i++ {
		bucket := rl.getBucket(method)
		if !bucket.Take() {
			t.Errorf("Expected Take %d to succeed before config change", i+1)
		}
	}

	newCfg := &DynamicConfig{
		RateLimit: &RateLimitDynamicConfig{
			DefaultCapacity:   20,
			DefaultRefillRate: "1s",
			DefaultRefillAmt:  10,
		},
	}

	rl.OnConfigChange(nil, newCfg)

	bucket := rl.getBucket(method)
	for i := 0; i < 20; i++ {
		if !bucket.Take() {
			t.Errorf("Expected Take %d to succeed after config change", i+1)
		}
	}
}

func TestCircuitBreakerUpdateConfig(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		ErrorThreshold:      0.9,
		MinRequests:         5,
		WindowSize:          10,
		OpenTimeout:         1 * time.Hour,
		HalfOpenMaxRequests: 3,
	})

	method := "/test/Method"

	for i := 0; i < 10; i++ {
		cb.recordResult(method, true)
	}

	if !cb.allowRequest(method) {
		t.Error("Expected request to be allowed - threshold not reached with 90% threshold")
	}

	cb.UpdateConfig(CircuitBreakerConfig{
		ErrorThreshold:      0.4,
		MinRequests:         5,
		WindowSize:          10,
		OpenTimeout:         1 * time.Hour,
		HalfOpenMaxRequests: 3,
	})

	for i := 0; i < 10; i++ {
		cb.recordResult(method, true)
	}

	if cb.allowRequest(method) {
		t.Error("Expected request to be blocked - threshold reached with 40% threshold")
	}
}

func TestCircuitBreakerOnConfigChange(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		ErrorThreshold:      0.9,
		MinRequests:         5,
		WindowSize:          10,
		OpenTimeout:         1 * time.Hour,
		HalfOpenMaxRequests: 3,
	})

	method := "/test/Method"

	for i := 0; i < 10; i++ {
		cb.recordResult(method, true)
	}

	if !cb.allowRequest(method) {
		t.Error("Expected request to be allowed before config change")
	}

	newCfg := &DynamicConfig{
		CircuitBreaker: &CircuitBreakerDynamicConfig{
			ErrorThreshold:      0.4,
			MinRequests:         5,
			WindowSize:          10,
			OpenTimeout:         "1h",
			HalfOpenMaxRequests: 3,
		},
	}

	cb.OnConfigChange(nil, newCfg)

	for i := 0; i < 10; i++ {
		cb.recordResult(method, true)
	}

	if cb.allowRequest(method) {
		t.Error("Expected request to be blocked after config change")
	}
}

func TestDistributedRateLimiterUpdateConfig(t *testing.T) {
	drl := &DistributedRateLimiter{
		config: RateLimitConfig{
			DefaultCapacity:   5,
			DefaultRefillRate: 1 * time.Hour,
			DefaultRefillAmt:  1,
		},
		localBuckets: make(map[string]*TokenBucket),
	}

	drl.UpdateConfig(RateLimitConfig{
		DefaultCapacity:   15,
		DefaultRefillRate: 1 * time.Hour,
		DefaultRefillAmt:  1,
	})

	capacity, _, _ := drl.getMethodConfig("/test/Method")
	if capacity != 15 {
		t.Errorf("Expected capacity 15 after update, got %d", capacity)
	}
}

func TestDynamicConfigPartialUpdates(t *testing.T) {
	rl := NewRateLimiter(RateLimitConfig{
		DefaultCapacity:   5,
		DefaultRefillRate: 1 * time.Hour,
		DefaultRefillAmt:  1,
	})

	cb := NewCircuitBreaker(CircuitBreakerConfig{
		ErrorThreshold:      0.5,
		MinRequests:         10,
		WindowSize:          20,
		OpenTimeout:         30 * time.Second,
		HalfOpenMaxRequests: 5,
	})

	onlyRateLimitCfg := &DynamicConfig{
		RateLimit: &RateLimitDynamicConfig{
			DefaultCapacity:   100,
			DefaultRefillRate: "1s",
			DefaultRefillAmt:  50,
		},
	}

	rl.OnConfigChange(nil, onlyRateLimitCfg)
	cb.OnConfigChange(nil, onlyRateLimitCfg)

	method := "/test/Method"
	bucket := rl.getBucket(method)
	for i := 0; i < 100; i++ {
		if !bucket.Take() {
			t.Errorf("Expected Take %d to succeed with new rate limit config", i+1)
		}
	}

	if cb.allowRequest(method) {
		t.Error("Circuit breaker should still work normally when only rate limit config is updated")
	}
}
