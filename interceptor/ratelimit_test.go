package interceptor

import (
	"testing"
	"time"
)

func TestTokenBucketTake(t *testing.T) {
	tb := NewTokenBucket(3, 100*time.Millisecond, 1)

	if !tb.Take() {
		t.Error("Expected Take to succeed")
	}
	if !tb.Take() {
		t.Error("Expected Take to succeed")
	}
	if !tb.Take() {
		t.Error("Expected Take to succeed")
	}
	if tb.Take() {
		t.Error("Expected Take to fail when bucket is empty")
	}

	time.Sleep(150 * time.Millisecond)
	if !tb.Take() {
		t.Error("Expected Take to succeed after refill")
	}
}

func TestTokenBucketRefill(t *testing.T) {
	tb := NewTokenBucket(5, 50*time.Millisecond, 2)

	for i := 0; i < 5; i++ {
		if !tb.Take() {
			t.Errorf("Expected Take %d to succeed", i+1)
		}
	}

	time.Sleep(120 * time.Millisecond)

	if !tb.Take() {
		t.Error("Expected Take to succeed after refill")
	}
	if !tb.Take() {
		t.Error("Expected Take to succeed after refill")
	}
	if !tb.Take() {
		t.Error("Expected Take to succeed after refill (2 refill periods)")
	}
	if !tb.Take() {
		t.Error("Expected Take to succeed after refill (2 refill periods)")
	}
	if tb.Take() {
		t.Error("Expected Take to fail - should only be refilled 4 tokens")
	}
}

func TestTokenBucketCapacityLimit(t *testing.T) {
	tb := NewTokenBucket(3, 10*time.Millisecond, 10)

	time.Sleep(50 * time.Millisecond)

	for i := 0; i < 3; i++ {
		if !tb.Take() {
			t.Errorf("Expected Take %d to succeed", i+1)
		}
	}
	if tb.Take() {
		t.Error("Expected Take to fail - bucket should be capped at capacity")
	}
}

func TestRateLimiterGetBucket(t *testing.T) {
	rl := NewRateLimiter(RateLimitConfig{
		DefaultCapacity:   10,
		DefaultRefillRate: 1 * time.Second,
		DefaultRefillAmt:  5,
		MethodOverrides: map[string]RateLimitMethodConfig{
			"/test/SpecialMethod": {
				Capacity:   3,
				RefillRate: 100 * time.Millisecond,
				RefillAmt:  1,
			},
		},
	})

	bucket1 := rl.getBucket("/test/Method1")
	bucket2 := rl.getBucket("/test/Method1")
	if bucket1 != bucket2 {
		t.Error("Expected same bucket for same method")
	}

	bucket3 := rl.getBucket("/test/SpecialMethod")
	if bucket3 == bucket1 {
		t.Error("Expected different bucket for different method")
	}
}

func TestRateLimiterMethodOverride(t *testing.T) {
	rl := NewRateLimiter(RateLimitConfig{
		DefaultCapacity:   10,
		DefaultRefillRate: 1 * time.Second,
		DefaultRefillAmt:  10,
		MethodOverrides: map[string]RateLimitMethodConfig{
			"/test/LimitedMethod": {
				Capacity:   2,
				RefillRate: 1 * time.Hour,
				RefillAmt:  1,
			},
		},
	})

	bucket := rl.getBucket("/test/LimitedMethod")

	if !bucket.Take() {
		t.Error("Expected Take 1 to succeed")
	}
	if !bucket.Take() {
		t.Error("Expected Take 2 to succeed")
	}
	if bucket.Take() {
		t.Error("Expected Take 3 to fail - limited to 2 capacity")
	}
}
