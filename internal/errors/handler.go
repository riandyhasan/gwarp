package errors

import (
	"context"
	"sync"
	"time"
)

// ErrorHandler defines the interface for error handling
type ErrorHandler interface {
	Handle(ctx context.Context, err *PipelineError) (*ErrorRecoveryResult, error)
	SetNext(handler ErrorHandler) ErrorHandler
}

// ErrorRecoveryResult represents the result of error recovery attempts
type ErrorRecoveryResult struct {
	Success      bool                   `json:"success"`
	Action       RecoveryAction         `json:"action"`
	RetryCount   int                    `json:"retry_count"`
	RecoveryTime time.Duration          `json:"recovery_time"`
	Error        *PipelineError         `json:"error,omitempty"`
	Metadata     map[string]interface{} `json:"metadata,omitempty"`
}

// BaseErrorHandler provides common functionality for error handlers
type BaseErrorHandler struct {
	next    ErrorHandler
	metrics *ErrorMetrics
	mutex   sync.RWMutex
}

// SetNext sets the next handler in the chain
func (h *BaseErrorHandler) SetNext(handler ErrorHandler) ErrorHandler {
	h.next = handler
	return handler
}

// Handle implements the chain of responsibility pattern
func (h *BaseErrorHandler) Handle(ctx context.Context, err *PipelineError) (*ErrorRecoveryResult, error) {
	// Update metrics
	h.updateMetrics(err)

	// Try to handle the error
	result, handled := h.tryHandle(ctx, err)
	if handled {
		return result, nil
	}

	// Pass to next handler if available
	if h.next != nil {
		return h.next.Handle(ctx, err)
	}

	// Default: return error as unrecoverable
	return &ErrorRecoveryResult{
		Success: false,
		Action:  RecoveryActionStop,
		Error:   err,
	}, nil
}

// tryHandle attempts to handle the error (to be implemented by concrete handlers)
func (h *BaseErrorHandler) tryHandle(ctx context.Context, err *PipelineError) (*ErrorRecoveryResult, bool) {
	return nil, false
}

// updateMetrics updates error metrics
func (h *BaseErrorHandler) updateMetrics(err *PipelineError) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if h.metrics == nil {
		h.metrics = &ErrorMetrics{
			ErrorsByType:     make(map[ErrorType]int64),
			ErrorsBySeverity: make(map[ErrorSeverity]int64),
		}
	}

	h.metrics.TotalErrors++
	h.metrics.ErrorsByType[err.Type]++
	h.metrics.ErrorsBySeverity[err.Severity]++
	h.metrics.LastErrorTime = time.Now()
}

// GetMetrics returns the current error metrics
func (h *BaseErrorHandler) GetMetrics() *ErrorMetrics {
	h.mutex.RLock()
	defer h.mutex.RUnlock()
	return h.metrics
}

// RetryHandler handles retryable errors
type RetryHandler struct {
	BaseErrorHandler
	maxRetries  int
	retryDelay  time.Duration
	backoffType BackoffType
}

// NewRetryHandler creates a new retry handler
func NewRetryHandler(maxRetries int, retryDelay time.Duration, backoffType BackoffType) *RetryHandler {
	return &RetryHandler{
		maxRetries:  maxRetries,
		retryDelay:  retryDelay,
		backoffType: backoffType,
	}
}

// tryHandle implements retry logic
func (h *RetryHandler) tryHandle(ctx context.Context, err *PipelineError) (*ErrorRecoveryResult, bool) {
	if !err.IsRetryable() {
		return nil, false
	}

	startTime := time.Now()

	// Check if we should retry
	if err.Context.RetryCount >= h.maxRetries {
		return &ErrorRecoveryResult{
			Success:    false,
			Action:     RecoveryActionStop,
			RetryCount: err.Context.RetryCount,
			Error:      err,
		}, true
	}

	// Calculate retry delay
	delay := err.GetRetryDelay(h.backoffType)

	// Wait before retry
	select {
	case <-ctx.Done():
		return &ErrorRecoveryResult{
			Success:    false,
			Action:     RecoveryActionStop,
			RetryCount: err.Context.RetryCount,
			Error:      err,
		}, true
	case <-time.After(delay):
		// Continue with retry
	}

	err.IncrementRetryCount()

	return &ErrorRecoveryResult{
		Success:      true,
		Action:       RecoveryActionRetry,
		RetryCount:   err.Context.RetryCount,
		RecoveryTime: time.Since(startTime),
		Error:        err,
	}, true
}

// FallbackHandler handles errors by switching to fallback strategies
type FallbackHandler struct {
	BaseErrorHandler
	fallbackStrategies map[ErrorType]RecoveryAction
}

// NewFallbackHandler creates a new fallback handler
func NewFallbackHandler() *FallbackHandler {
	return &FallbackHandler{
		fallbackStrategies: make(map[ErrorType]RecoveryAction),
	}
}

// AddFallbackStrategy adds a fallback strategy for an error type
func (h *FallbackHandler) AddFallbackStrategy(errType ErrorType, action RecoveryAction) {
	h.fallbackStrategies[errType] = action
}

// tryHandle implements fallback logic
func (h *FallbackHandler) tryHandle(ctx context.Context, err *PipelineError) (*ErrorRecoveryResult, bool) {
	action, exists := h.fallbackStrategies[err.Type]
	if !exists {
		return nil, false
	}

	return &ErrorRecoveryResult{
		Success:  true,
		Action:   action,
		Error:    err,
		Metadata: map[string]interface{}{"fallback_strategy": string(action)},
	}, true
}

// ThresholdHandler handles errors based on thresholds
type ThresholdHandler struct {
	BaseErrorHandler
	thresholds map[ErrorType]*ErrorThreshold
	errorCount map[ErrorType]int
	lastErrors map[ErrorType][]time.Time
}

// NewThresholdHandler creates a new threshold handler
func NewThresholdHandler() *ThresholdHandler {
	return &ThresholdHandler{
		thresholds: make(map[ErrorType]*ErrorThreshold),
		errorCount: make(map[ErrorType]int),
		lastErrors: make(map[ErrorType][]time.Time),
	}
}

// AddThreshold adds a threshold for an error type
func (h *ThresholdHandler) AddThreshold(errType ErrorType, threshold *ErrorThreshold) {
	h.thresholds[errType] = threshold
}

// tryHandle implements threshold-based logic
func (h *ThresholdHandler) tryHandle(ctx context.Context, err *PipelineError) (*ErrorRecoveryResult, bool) {
	threshold, exists := h.thresholds[err.Type]
	if !exists {
		return nil, false
	}

	h.mutex.Lock()
	defer h.mutex.Unlock()

	// Update error count
	h.errorCount[err.Type]++

	// Update last errors list
	if h.lastErrors[err.Type] == nil {
		h.lastErrors[err.Type] = make([]time.Time, 0)
	}
	h.lastErrors[err.Type] = append(h.lastErrors[err.Type], time.Now())

	// Keep only recent errors within the time window
	cutoff := time.Now().Add(-threshold.TimeWindow)
	recentErrors := 0
	for _, t := range h.lastErrors[err.Type] {
		if t.After(cutoff) {
			recentErrors++
		}
	}

	// Check if threshold exceeded
	if recentErrors > threshold.MaxErrorsPerMinute {
		return &ErrorRecoveryResult{
			Success: false,
			Action:  RecoveryActionStop,
			Error:   err,
			Metadata: map[string]interface{}{
				"threshold_exceeded": true,
				"error_count":        recentErrors,
				"max_errors":         threshold.MaxErrorsPerMinute,
			},
		}, true
	}

	return &ErrorRecoveryResult{
		Success: true,
		Action:  RecoveryActionContinue,
		Error:   err,
	}, true
}

// CircuitBreakerHandler implements circuit breaker pattern
type CircuitBreakerHandler struct {
	BaseErrorHandler
	failureThreshold int
	timeout          time.Duration
	state            CircuitBreakerState
	lastFailureTime  time.Time
	failureCount     int
	mutex            sync.RWMutex
}

// CircuitBreakerState represents the state of a circuit breaker
type CircuitBreakerState string

const (
	CircuitBreakerStateClosed   CircuitBreakerState = "closed"
	CircuitBreakerStateOpen     CircuitBreakerState = "open"
	CircuitBreakerStateHalfOpen CircuitBreakerState = "half_open"
)

// NewCircuitBreakerHandler creates a new circuit breaker handler
func NewCircuitBreakerHandler(failureThreshold int, timeout time.Duration) *CircuitBreakerHandler {
	return &CircuitBreakerHandler{
		failureThreshold: failureThreshold,
		timeout:          timeout,
		state:            CircuitBreakerStateClosed,
	}
}

// tryHandle implements circuit breaker logic
func (h *CircuitBreakerHandler) tryHandle(ctx context.Context, err *PipelineError) (*ErrorRecoveryResult, bool) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	switch h.state {
	case CircuitBreakerStateClosed:
		// Allow requests, track failures
		if err.Severity == ErrorSeverityHigh || err.Severity == ErrorSeverityCritical {
			h.failureCount++
			if h.failureCount >= h.failureThreshold {
				h.state = CircuitBreakerStateOpen
				h.lastFailureTime = time.Now()
				return &ErrorRecoveryResult{
					Success: false,
					Action:  RecoveryActionStop,
					Error:   err,
					Metadata: map[string]interface{}{
						"circuit_breaker": "opened",
						"failure_count":   h.failureCount,
					},
				}, true
			}
		}
		return &ErrorRecoveryResult{
			Success: true,
			Action:  RecoveryActionRetry,
			Error:   err,
		}, true

	case CircuitBreakerStateOpen:
		// Check if timeout has passed
		if time.Since(h.lastFailureTime) > h.timeout {
			h.state = CircuitBreakerStateHalfOpen
			return &ErrorRecoveryResult{
				Success: true,
				Action:  RecoveryActionRetry,
				Error:   err,
				Metadata: map[string]interface{}{
					"circuit_breaker": "half_open",
				},
			}, true
		}
		return &ErrorRecoveryResult{
			Success: false,
			Action:  RecoveryActionStop,
			Error:   err,
			Metadata: map[string]interface{}{
				"circuit_breaker": "open",
			},
		}, true

	case CircuitBreakerStateHalfOpen:
		// Allow one request to test
		if err.Severity == ErrorSeverityHigh || err.Severity == ErrorSeverityCritical {
			h.state = CircuitBreakerStateOpen
			h.lastFailureTime = time.Now()
			return &ErrorRecoveryResult{
				Success: false,
				Action:  RecoveryActionStop,
				Error:   err,
				Metadata: map[string]interface{}{
					"circuit_breaker": "reopened",
				},
			}, true
		}
		// Success, close the circuit
		h.state = CircuitBreakerStateClosed
		h.failureCount = 0
		return &ErrorRecoveryResult{
			Success: true,
			Action:  RecoveryActionRetry,
			Error:   err,
			Metadata: map[string]interface{}{
				"circuit_breaker": "closed",
			},
		}, true
	}

	return nil, false
}

// GetState returns the current circuit breaker state
func (h *CircuitBreakerHandler) GetState() CircuitBreakerState {
	h.mutex.RLock()
	defer h.mutex.RUnlock()
	return h.state
}

// ErrorHandlerChain represents a chain of error handlers
type ErrorHandlerChain struct {
	firstHandler ErrorHandler
	lastHandler  ErrorHandler
}

// NewErrorHandlerChain creates a new error handler chain
func NewErrorHandlerChain() *ErrorHandlerChain {
	return &ErrorHandlerChain{}
}

// AddHandler adds a handler to the chain
func (c *ErrorHandlerChain) AddHandler(handler ErrorHandler) {
	if c.firstHandler == nil {
		c.firstHandler = handler
		c.lastHandler = handler
	} else {
		c.lastHandler.SetNext(handler)
		c.lastHandler = handler
	}
}

// Handle processes an error through the entire chain
func (c *ErrorHandlerChain) Handle(ctx context.Context, err *PipelineError) (*ErrorRecoveryResult, error) {
	if c.firstHandler == nil {
		return &ErrorRecoveryResult{
			Success: false,
			Action:  RecoveryActionStop,
			Error:   err,
		}, nil
	}
	return c.firstHandler.Handle(ctx, err)
}
