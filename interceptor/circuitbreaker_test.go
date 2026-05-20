package interceptor

import (
	"testing"
	"time"
)

func TestCircuitBreakerClosedState(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		ErrorThreshold:      0.5,
		MinRequests:         5,
		WindowSize:          10,
		OpenTimeout:         10 * time.Second,
		HalfOpenMaxRequests: 3,
	})

	method := "/test/Method"

	if !cb.allowRequest(method) {
		t.Error("Expected request to be allowed in closed state")
	}

	for i := 0; i < 5; i++ {
		cb.recordResult(method, false)
	}

	if !cb.allowRequest(method) {
		t.Error("Expected request to be allowed after successful requests")
	}
}

func TestCircuitBreakerOpensOnHighErrorRate(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		ErrorThreshold:      0.5,
		MinRequests:         3,
		WindowSize:          10,
		OpenTimeout:         10 * time.Second,
		HalfOpenMaxRequests: 3,
	})

	method := "/test/Method"

	for i := 0; i < 10; i++ {
		cb.recordResult(method, true)
	}

	if cb.allowRequest(method) {
		t.Error("Expected request to be rejected when circuit is open")
	}
}

func TestCircuitBreakerHalfOpenState(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		ErrorThreshold:      0.5,
		MinRequests:         3,
		WindowSize:          10,
		OpenTimeout:         50 * time.Millisecond,
		HalfOpenMaxRequests: 3,
	})

	method := "/test/Method"

	for i := 0; i < 10; i++ {
		cb.recordResult(method, true)
	}

	if cb.allowRequest(method) {
		t.Error("Expected request to be rejected when circuit is open")
	}

	time.Sleep(100 * time.Millisecond)

	if !cb.allowRequest(method) {
		t.Error("Expected request to be allowed in half-open state after timeout")
	}
}

func TestCircuitBreakerClosesAfterSuccessInHalfOpen(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		ErrorThreshold:      0.5,
		MinRequests:         3,
		WindowSize:          10,
		OpenTimeout:         50 * time.Millisecond,
		HalfOpenMaxRequests: 3,
	})

	method := "/test/Method"

	for i := 0; i < 10; i++ {
		cb.recordResult(method, true)
	}

	time.Sleep(100 * time.Millisecond)

	for i := 0; i < 3; i++ {
		cb.recordResult(method, false)
	}

	if !cb.allowRequest(method) {
		t.Error("Expected circuit to be closed after successful half-open requests")
	}
}

func TestCircuitBreakerReopensOnErrorInHalfOpen(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		ErrorThreshold:      0.5,
		MinRequests:         3,
		WindowSize:          10,
		OpenTimeout:         50 * time.Millisecond,
		HalfOpenMaxRequests: 3,
	})

	method := "/test/Method"

	for i := 0; i < 10; i++ {
		cb.recordResult(method, true)
	}

	time.Sleep(100 * time.Millisecond)

	cb.recordResult(method, true)

	if cb.allowRequest(method) {
		t.Error("Expected circuit to reopen after error in half-open state")
	}
}

func TestCircuitBreakerIndependentMethods(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		ErrorThreshold:      0.5,
		MinRequests:         3,
		WindowSize:          10,
		OpenTimeout:         10 * time.Second,
		HalfOpenMaxRequests: 3,
	})

	method1 := "/test/Method1"
	method2 := "/test/Method2"

	for i := 0; i < 10; i++ {
		cb.recordResult(method1, true)
	}

	if cb.allowRequest(method1) {
		t.Error("Expected method1 circuit to be open")
	}

	if !cb.allowRequest(method2) {
		t.Error("Expected method2 circuit to be closed (independent)")
	}
}

func TestCircuitBreakerDefaultConfig(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{})

	if cb.errorThreshold != 0.5 {
		t.Errorf("Expected default error threshold 0.5, got %f", cb.errorThreshold)
	}
	if cb.minRequests != 10 {
		t.Errorf("Expected default min requests 10, got %d", cb.minRequests)
	}
	if cb.windowSize != 20 {
		t.Errorf("Expected default window size 20, got %d", cb.windowSize)
	}
	if cb.openTimeout != 30*time.Second {
		t.Errorf("Expected default open timeout 30s, got %v", cb.openTimeout)
	}
	if cb.halfOpenMaxRequests != 5 {
		t.Errorf("Expected default half-open max requests 5, got %d", cb.halfOpenMaxRequests)
	}
}

func TestErrorWindow(t *testing.T) {
	w := newErrorWindow(5)

	for i := 0; i < 3; i++ {
		w.add(true)
	}
	for i := 0; i < 2; i++ {
		w.add(false)
	}

	rate := w.errorRate()
	if rate != 0.6 {
		t.Errorf("Expected error rate 0.6, got %f", rate)
	}

	for i := 0; i < 5; i++ {
		w.add(false)
	}

	rate = w.errorRate()
	if rate != 0.0 {
		t.Errorf("Expected error rate 0.0 after all false, got %f", rate)
	}
}
