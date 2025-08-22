package errors

import (
	"context"
	"math"
	"math/rand"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/internal/utils"
)

// RetryPolicy defines the retry behavior
type RetryPolicy struct {
	MaxAttempts     int           `json:"max_attempts"`
	InitialDelay    time.Duration `json:"initial_delay"`
	MaxDelay        time.Duration `json:"max_delay"`
	BackoffType     BackoffType   `json:"backoff_type"`
	JitterFactor    float64       `json:"jitter_factor"`
	RetryableErrors []ErrorType   `json:"retryable_errors"`
	StopOnError     []ErrorType   `json:"stop_on_error"`
}

// RetryResult represents the result of a retry operation
type RetryResult struct {
	Success       bool                   `json:"success"`
	Attempts      int                    `json:"attempts"`
	TotalDuration time.Duration          `json:"total_duration"`
	LastError     *PipelineError         `json:"last_error,omitempty"`
	Errors        []*PipelineError       `json:"errors,omitempty"`
	Metadata      map[string]interface{} `json:"metadata,omitempty"`
}

// RetryableFunction represents a function that can be retried
type RetryableFunction func(ctx context.Context) error

// RetryableFunctionWithResult represents a function that returns a result and can be retried
type RetryableFunctionWithResult func(ctx context.Context) (interface{}, error)

// RetryManager manages retry operations
type RetryManager struct {
	policies map[string]*RetryPolicy
	mutex    sync.RWMutex
}

// NewRetryManager creates a new retry manager
func NewRetryManager() *RetryManager {
	return &RetryManager{
		policies: make(map[string]*RetryPolicy),
	}
}

// AddPolicy adds a retry policy
func (rm *RetryManager) AddPolicy(name string, policy *RetryPolicy) {
	rm.mutex.Lock()
	defer rm.mutex.Unlock()
	rm.policies[name] = policy
}

// GetPolicy retrieves a retry policy
func (rm *RetryManager) GetPolicy(name string) (*RetryPolicy, bool) {
	rm.mutex.RLock()
	defer rm.mutex.RUnlock()
	policy, exists := rm.policies[name]
	return policy, exists
}

// Retry executes a function with retry logic
func (rm *RetryManager) Retry(ctx context.Context, policyName string, fn RetryableFunction) *RetryResult {
	policy, exists := rm.GetPolicy(policyName)
	if !exists {
		return &RetryResult{
			Success:   false,
			LastError: NewPipelineError(ErrorTypeUnknown, ErrorSeverityHigh, "retry policy not found", nil),
		}
	}

	return rm.retryWithPolicy(ctx, policy, fn)
}

// RetryWithResult executes a function that returns a result with retry logic
func (rm *RetryManager) RetryWithResult(ctx context.Context, policyName string, fn RetryableFunctionWithResult) (interface{}, *RetryResult) {
	policy, exists := rm.GetPolicy(policyName)
	if !exists {
		return nil, &RetryResult{
			Success:   false,
			LastError: NewPipelineError(ErrorTypeUnknown, ErrorSeverityHigh, "retry policy not found", nil),
		}
	}

	var result interface{}
	var lastErr error
	var errors []*PipelineError

	startTime := time.Now()
	attempt := 0

	for attempt < policy.MaxAttempts {
		attempt++

		// Execute the function
		result, lastErr = fn(ctx)

		// If no error, return success
		if lastErr == nil {
			return result, &RetryResult{
				Success:       true,
				Attempts:      attempt,
				TotalDuration: time.Since(startTime),
				Errors:        errors,
			}
		}

		// Convert error to PipelineError if needed
		var pipelineErr *PipelineError
		if pe, ok := lastErr.(*PipelineError); ok {
			pipelineErr = pe
		} else {
			pipelineErr = NewPipelineError(ErrorTypeUnknown, ErrorSeverityMedium, lastErr.Error(), lastErr)
		}

		errors = append(errors, pipelineErr)

		// Check if we should stop on this error
		if rm.shouldStopOnError(pipelineErr, policy) {
			break
		}

		// Check if error is retryable
		if !rm.isRetryableError(pipelineErr, policy) {
			break
		}

		// If this is the last attempt, don't wait
		if attempt >= policy.MaxAttempts {
			break
		}

		// Calculate delay
		delay := rm.calculateDelay(policy, attempt)

		// Wait before next attempt
		select {
		case <-ctx.Done():
			return result, &RetryResult{
				Success:       false,
				Attempts:      attempt,
				TotalDuration: time.Since(startTime),
				LastError:     pipelineErr,
				Errors:        errors,
				Metadata:      map[string]interface{}{"cancelled": true},
			}
		case <-time.After(delay):
			// Continue to next attempt
		}
	}

	return result, &RetryResult{
		Success:       false,
		Attempts:      attempt,
		TotalDuration: time.Since(startTime),
		LastError:     errors[len(errors)-1],
		Errors:        errors,
	}
}

// retryWithPolicy executes a function with a specific retry policy
func (rm *RetryManager) retryWithPolicy(ctx context.Context, policy *RetryPolicy, fn RetryableFunction) *RetryResult {
	var lastErr error
	var errors []*PipelineError

	startTime := time.Now()
	attempt := 0

	for attempt < policy.MaxAttempts {
		attempt++

		// Execute the function
		lastErr = fn(ctx)

		// If no error, return success
		if lastErr == nil {
			return &RetryResult{
				Success:       true,
				Attempts:      attempt,
				TotalDuration: time.Since(startTime),
				Errors:        errors,
			}
		}

		// Convert error to PipelineError if needed
		var pipelineErr *PipelineError
		if pe, ok := lastErr.(*PipelineError); ok {
			pipelineErr = pe
		} else {
			pipelineErr = NewPipelineError(ErrorTypeUnknown, ErrorSeverityMedium, lastErr.Error(), lastErr)
		}

		errors = append(errors, pipelineErr)

		// Check if we should stop on this error
		if rm.shouldStopOnError(pipelineErr, policy) {
			break
		}

		// Check if error is retryable
		if !rm.isRetryableError(pipelineErr, policy) {
			break
		}

		// If this is the last attempt, don't wait
		if attempt >= policy.MaxAttempts {
			break
		}

		// Calculate delay
		delay := rm.calculateDelay(policy, attempt)

		// Wait before next attempt
		select {
		case <-ctx.Done():
			return &RetryResult{
				Success:       false,
				Attempts:      attempt,
				TotalDuration: time.Since(startTime),
				LastError:     pipelineErr,
				Errors:        errors,
				Metadata:      map[string]interface{}{"cancelled": true},
			}
		case <-time.After(delay):
			// Continue to next attempt
		}
	}

	return &RetryResult{
		Success:       false,
		Attempts:      attempt,
		TotalDuration: time.Since(startTime),
		LastError:     errors[len(errors)-1],
		Errors:        errors,
	}
}

// calculateDelay calculates the delay for the next retry attempt
func (rm *RetryManager) calculateDelay(policy *RetryPolicy, attempt int) time.Duration {
	var delay time.Duration

	switch policy.BackoffType {
	case BackoffTypeFixed:
		delay = policy.InitialDelay

	case BackoffTypeLinear:
		delay = policy.InitialDelay * time.Duration(attempt)

	case BackoffTypeExponential:
		delay = policy.InitialDelay * time.Duration(math.Pow(2, float64(attempt-1)))

	case BackoffTypeFibonacci:
		delay = policy.InitialDelay * time.Duration(utils.Fibonacci(attempt))

	case BackoffTypeJitter:
		baseDelay := policy.InitialDelay * time.Duration(math.Pow(2, float64(attempt-1)))
		delay = rm.addJitter(baseDelay, policy.JitterFactor)

	default:
		delay = policy.InitialDelay
	}

	// Cap the delay at the maximum
	if delay > policy.MaxDelay {
		delay = policy.MaxDelay
	}

	return delay
}

// addJitter adds random jitter to a delay
func (rm *RetryManager) addJitter(delay time.Duration, jitterFactor float64) time.Duration {
	if jitterFactor <= 0 {
		return delay
	}

	jitter := float64(delay) * jitterFactor * (rand.Float64()*2 - 1) // ±jitterFactor
	return delay + time.Duration(jitter)
}

// isRetryableError checks if an error is retryable according to the policy
func (rm *RetryManager) isRetryableError(err *PipelineError, policy *RetryPolicy) bool {
	// If no specific retryable errors are defined, retry all errors
	if len(policy.RetryableErrors) == 0 {
		return true
	}

	// Check if the error type is in the retryable list
	for _, retryableType := range policy.RetryableErrors {
		if err.Type == retryableType {
			return true
		}
	}

	return false
}

// shouldStopOnError checks if we should stop retrying on this error
func (rm *RetryManager) shouldStopOnError(err *PipelineError, policy *RetryPolicy) bool {
	// Check if the error type is in the stop list
	for _, stopType := range policy.StopOnError {
		if err.Type == stopType {
			return true
		}
	}

	// Stop on critical errors
	if err.Severity == ErrorSeverityCritical {
		return true
	}

	return false
}

// DefaultRetryPolicies provides common retry policy configurations
func DefaultRetryPolicies() map[string]*RetryPolicy {
	return map[string]*RetryPolicy{
		"connection": {
			MaxAttempts:  5,
			InitialDelay: constants.DefaultRetryDelayMilliseconds * time.Millisecond,
			MaxDelay:     30 * time.Second,
			BackoffType:  BackoffTypeExponential,
			JitterFactor: 0.1,
			RetryableErrors: []ErrorType{
				ErrorTypeConnection,
				ErrorTypeNetwork,
				ErrorTypeTimeout,
			},
			StopOnError: []ErrorType{
				ErrorTypeAuthentication,
				ErrorTypeAuthorization,
			},
		},
		"data_processing": {
			MaxAttempts:  3,
			InitialDelay: 100 * time.Millisecond,
			MaxDelay:     5 * time.Second,
			BackoffType:  BackoffTypeLinear,
			JitterFactor: 0.05,
			RetryableErrors: []ErrorType{
				ErrorTypeValidation,
				ErrorTypeResourceLimit,
			},
			StopOnError: []ErrorType{
				ErrorTypeDataCorruption,
				ErrorTypeSystem,
			},
		},
		"api_rate_limit": {
			MaxAttempts:  10,
			InitialDelay: time.Second,
			MaxDelay:     60 * time.Second,
			BackoffType:  BackoffTypeExponential,
			JitterFactor: 0.2,
			RetryableErrors: []ErrorType{
				ErrorTypeRateLimit,
				ErrorTypeTimeout,
			},
			StopOnError: []ErrorType{
				ErrorTypeAuthentication,
				ErrorTypeAuthorization,
			},
		},
	}
}
