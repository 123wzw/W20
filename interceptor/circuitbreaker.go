package interceptor

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type CircuitState int

const (
	StateClosed CircuitState = iota
	StateHalfOpen
	StateOpen
)

type errorWindow struct {
	requests   []bool
	startIndex int
	size       int
}

func newErrorWindow(size int) *errorWindow {
	return &errorWindow{
		requests: make([]bool, size),
		size:     size,
	}
}

func (w *errorWindow) add(isError bool) {
	w.requests[w.startIndex] = isError
	w.startIndex = (w.startIndex + 1) % w.size
}

func (w *errorWindow) errorRate() float64 {
	total := 0
	errors := 0
	for _, isErr := range w.requests {
		total++
		if isErr {
			errors++
		}
	}
	if total == 0 {
		return 0
	}
	return float64(errors) / float64(total)
}

func (w *errorWindow) reset() {
	w.requests = make([]bool, w.size)
	w.startIndex = 0
}

type methodState struct {
	state          CircuitState
	openTime       time.Time
	halfOpenCount  int
	window         *errorWindow
}

type CircuitBreaker struct {
	mu                  sync.RWMutex
	configMu            sync.RWMutex
	errorThreshold      float64
	minRequests         int
	windowSize          int
	openTimeout         time.Duration
	halfOpenMaxRequests int
	methodStates        map[string]*methodState
}

type CircuitBreakerConfig struct {
	ErrorThreshold      float64
	MinRequests         int
	WindowSize          int
	OpenTimeout         time.Duration
	HalfOpenMaxRequests int
}

func NewCircuitBreaker(config CircuitBreakerConfig) *CircuitBreaker {
	if config.ErrorThreshold <= 0 || config.ErrorThreshold > 1 {
		config.ErrorThreshold = 0.5
	}
	if config.MinRequests <= 0 {
		config.MinRequests = 10
	}
	if config.WindowSize <= 0 {
		config.WindowSize = 20
	}
	if config.OpenTimeout <= 0 {
		config.OpenTimeout = 30 * time.Second
	}
	if config.HalfOpenMaxRequests <= 0 {
		config.HalfOpenMaxRequests = 5
	}

	return &CircuitBreaker{
		errorThreshold:      config.ErrorThreshold,
		minRequests:         config.MinRequests,
		windowSize:          config.WindowSize,
		openTimeout:         config.OpenTimeout,
		halfOpenMaxRequests: config.HalfOpenMaxRequests,
		methodStates:        make(map[string]*methodState),
	}
}

func (cb *CircuitBreaker) getMethodState(method string) *methodState {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	ms, exists := cb.methodStates[method]
	if !exists {
		ms = &methodState{
			state:  StateClosed,
			window: newErrorWindow(cb.windowSize),
		}
		cb.methodStates[method] = ms
	}
	return ms
}

func (cb *CircuitBreaker) getState(method string) CircuitState {
	ms := cb.getMethodState(method)

	cb.mu.RLock()
	state := ms.state
	openTime := ms.openTime
	cb.mu.RUnlock()

	cb.configMu.RLock()
	openTimeout := cb.openTimeout
	cb.configMu.RUnlock()

	if state == StateOpen && time.Since(openTime) >= openTimeout {
		cb.mu.Lock()
		ms.state = StateHalfOpen
		ms.halfOpenCount = 0
		cb.mu.Unlock()
		return StateHalfOpen
	}
	return state
}

func (cb *CircuitBreaker) recordResult(method string, isError bool) {
	ms := cb.getMethodState(method)

	cb.mu.Lock()
	ms.window.add(isError)
	currentState := ms.state
	cb.mu.Unlock()

	if currentState == StateHalfOpen {
		cb.mu.Lock()
		ms.halfOpenCount++
		count := ms.halfOpenCount
		cb.mu.Unlock()

		if isError {
			cb.trip(method)
			return
		}

		cb.configMu.RLock()
		halfOpenMax := cb.halfOpenMaxRequests
		cb.configMu.RUnlock()

		if count >= halfOpenMax {
			cb.mu.Lock()
			ms.state = StateClosed
			ms.window.reset()
			ms.openTime = time.Time{}
			ms.halfOpenCount = 0
			cb.mu.Unlock()
		}
		return
	}

	cb.mu.RLock()
	errorRate := ms.window.errorRate()
	cb.mu.RUnlock()

	cb.configMu.RLock()
	threshold := cb.errorThreshold
	cb.configMu.RUnlock()

	if errorRate >= threshold {
		cb.trip(method)
	}
}

func (cb *CircuitBreaker) trip(method string) {
	ms := cb.getMethodState(method)

	cb.mu.Lock()
	defer cb.mu.Unlock()

	ms.state = StateOpen
	ms.openTime = time.Now()
	ms.halfOpenCount = 0
}

func (cb *CircuitBreaker) allowRequest(method string) bool {
	state := cb.getState(method)

	switch state {
	case StateClosed:
		return true
	case StateOpen:
		return false
	case StateHalfOpen:
		ms := cb.getMethodState(method)
		cb.mu.RLock()
		count := ms.halfOpenCount
		cb.mu.RUnlock()
		cb.configMu.RLock()
		halfOpenMax := cb.halfOpenMaxRequests
		cb.configMu.RUnlock()
		return count < halfOpenMax
	default:
		return false
	}
}

func (cb *CircuitBreaker) UpdateConfig(config CircuitBreakerConfig) {
	cb.configMu.Lock()
	cb.errorThreshold = config.ErrorThreshold
	cb.minRequests = config.MinRequests
	cb.windowSize = config.WindowSize
	cb.openTimeout = config.OpenTimeout
	cb.halfOpenMaxRequests = config.HalfOpenMaxRequests
	cb.configMu.Unlock()

	cb.mu.Lock()
	for _, ms := range cb.methodStates {
		ms.window = newErrorWindow(config.WindowSize)
	}
	cb.mu.Unlock()
}

func (cb *CircuitBreaker) OnConfigChange(oldCfg, newCfg *DynamicConfig) {
	if newCfg.CircuitBreaker != nil {
		cb.UpdateConfig(newCfg.CircuitBreaker.ToCircuitBreakerConfig())
	}
}

func (cb *CircuitBreaker) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		method := info.FullMethod

		if !cb.allowRequest(method) {
			return nil, status.Errorf(codes.Unavailable, "circuit breaker is open for method %s", method)
		}

		resp, err := handler(ctx, req)

		isError := err != nil
		cb.recordResult(method, isError)

		return resp, err
	}
}

func (cb *CircuitBreaker) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		method := info.FullMethod

		if !cb.allowRequest(method) {
			return status.Errorf(codes.Unavailable, "circuit breaker is open for method %s", method)
		}

		err := handler(srv, ss)

		isError := err != nil
		cb.recordResult(method, isError)

		return err
	}
}

func (cb *CircuitBreaker) UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if !cb.allowRequest(method) {
			return status.Errorf(codes.Unavailable, "circuit breaker is open for method %s", method)
		}

		err := invoker(ctx, method, req, reply, cc, opts...)

		isError := err != nil
		cb.recordResult(method, isError)

		return err
	}
}

func (cb *CircuitBreaker) StreamClientInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if !cb.allowRequest(method) {
			return nil, status.Errorf(codes.Unavailable, "circuit breaker is open for method %s", method)
		}

		clientStream, err := streamer(ctx, desc, cc, method, opts...)

		isError := err != nil
		cb.recordResult(method, isError)

		return clientStream, err
	}
}
