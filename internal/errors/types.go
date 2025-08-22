package errors

import (
	"fmt"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/internal/utils"
)

// ErrorType represents different categories of errors
type ErrorType string

const (
	ErrorTypeConnection     ErrorType = "connection"
	ErrorTypeTimeout        ErrorType = "timeout"
	ErrorTypeValidation     ErrorType = "validation"
	ErrorTypeDataCorruption ErrorType = "data_corruption"
	ErrorTypeResourceLimit  ErrorType = "resource_limit"
	ErrorTypeNetwork        ErrorType = "network"
	ErrorTypeAuthentication ErrorType = "authentication"
	ErrorTypeAuthorization  ErrorType = "authorization"
	ErrorTypeRateLimit      ErrorType = "rate_limit"
	ErrorTypeSystem         ErrorType = "system"
	ErrorTypeUnknown        ErrorType = "unknown"
)

// ErrorSeverity represents the severity level of an error
type ErrorSeverity string

const (
	ErrorSeverityLow      ErrorSeverity = "low"
	ErrorSeverityMedium   ErrorSeverity = "medium"
	ErrorSeverityHigh     ErrorSeverity = "high"
	ErrorSeverityCritical ErrorSeverity = "critical"
)

// ErrorContext provides additional context about an error
type ErrorContext struct {
	StageID     string                 `json:"stage_id,omitempty"`
	PartitionID string                 `json:"partition_id,omitempty"`
	BatchID     string                 `json:"batch_id,omitempty"`
	RecordIndex int                    `json:"record_index,omitempty"`
	Operation   string                 `json:"operation,omitempty"`
	Resource    string                 `json:"resource,omitempty"`
	RetryCount  int                    `json:"retry_count,omitempty"`
	Timestamp   time.Time              `json:"timestamp"`
	Duration    time.Duration          `json:"duration,omitempty"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
}

// PipelineError represents a comprehensive error with recovery information
type PipelineError struct {
	ID          string                 `json:"id"`
	Type        ErrorType              `json:"type"`
	Severity    ErrorSeverity          `json:"severity"`
	Message     string                 `json:"message"`
	OriginalErr error                  `json:"original_error,omitempty"`
	Context     *ErrorContext          `json:"context,omitempty"`
	Recoverable bool                   `json:"recoverable"`
	Retryable   bool                   `json:"retryable"`
	MaxRetries  int                    `json:"max_retries"`
	RetryDelay  time.Duration          `json:"retry_delay"`
	Properties  map[string]interface{} `json:"properties,omitempty"`
	CreatedAt   time.Time              `json:"created_at"`
}

// ErrorRecoveryStrategy defines how to handle different types of errors
type ErrorRecoveryStrategy struct {
	ErrorType      ErrorType              `json:"error_type"`
	Severity       ErrorSeverity          `json:"severity"`
	MaxRetries     int                    `json:"max_retries"`
	RetryDelay     time.Duration          `json:"retry_delay"`
	BackoffType    BackoffType            `json:"backoff_type"`
	RecoveryAction RecoveryAction         `json:"recovery_action"`
	Conditions     map[string]interface{} `json:"conditions,omitempty"`
}

// BackoffType represents different retry backoff strategies
type BackoffType string

const (
	BackoffTypeFixed       BackoffType = "fixed"
	BackoffTypeLinear      BackoffType = "linear"
	BackoffTypeExponential BackoffType = "exponential"
	BackoffTypeFibonacci   BackoffType = "fibonacci"
	BackoffTypeJitter      BackoffType = "jitter"
)

// RecoveryAction defines what action to take for error recovery
type RecoveryAction string

const (
	RecoveryActionRetry    RecoveryAction = "retry"
	RecoveryActionSkip     RecoveryAction = "skip"
	RecoveryActionFallback RecoveryAction = "fallback"
	RecoveryActionRollback RecoveryAction = "rollback"
	RecoveryActionContinue RecoveryAction = "continue"
	RecoveryActionStop     RecoveryAction = "stop"
	RecoveryActionManual   RecoveryAction = "manual"
)

// ErrorThreshold represents error rate thresholds
type ErrorThreshold struct {
	MaxErrorsPerMinute   int           `json:"max_errors_per_minute"`
	MaxErrorPercentage   float64       `json:"max_error_percentage"`
	MaxConsecutiveErrors int           `json:"max_consecutive_errors"`
	TimeWindow           time.Duration `json:"time_window"`
}

// ErrorMetrics tracks error statistics
type ErrorMetrics struct {
	TotalErrors         int64                   `json:"total_errors"`
	RecoveredErrors     int64                   `json:"recovered_errors"`
	UnrecoveredErrors   int64                   `json:"unrecovered_errors"`
	ErrorsByType        map[ErrorType]int64     `json:"errors_by_type"`
	ErrorsBySeverity    map[ErrorSeverity]int64 `json:"errors_by_severity"`
	AverageRecoveryTime time.Duration           `json:"average_recovery_time"`
	LastErrorTime       time.Time               `json:"last_error_time"`
}

// NewPipelineError creates a new pipeline error
//
// Params:
// - errType: the type of error
// - severity: the severity level of the error
// - message: the error message
// - originalErr: the original error that caused this pipeline error
//
// Return:
// - *PipelineError: the created pipeline error
func NewPipelineError(errType ErrorType, severity ErrorSeverity, message string, originalErr error) *PipelineError {
	return &PipelineError{
		ID:          utils.GenerateErrorID(),
		Type:        errType,
		Severity:    severity,
		Message:     message,
		OriginalErr: originalErr,
		Context:     &ErrorContext{Timestamp: time.Now()},
		Recoverable: true,
		Retryable:   true,
		MaxRetries:  constants.DefaultRetryAttempts,
		RetryDelay:  time.Duration(constants.DefaultRetryDelaySeconds) * time.Second,
		Properties:  make(map[string]interface{}),
		CreatedAt:   time.Now(),
	}
}

// Error implements the error interface
//
// Return:
// - string: the formatted error message
func (e *PipelineError) Error() string {
	if e.OriginalErr != nil {
		return fmt.Sprintf("%s: %s (original: %v)", e.Type, e.Message, e.OriginalErr)
	}
	return fmt.Sprintf("%s: %s", e.Type, e.Message)
}

// Unwrap returns the original error
//
// Return:
// - error: the original error
func (e *PipelineError) Unwrap() error {
	return e.OriginalErr
}

// WithContext adds context to the error
//
// Params:
// - ctx: the error context to add
//
// Return:
// - *PipelineError: the error with context added
func (e *PipelineError) WithContext(ctx *ErrorContext) *PipelineError {
	e.Context = ctx
	return e
}

// WithRetryConfig sets retry configuration
//
// Params:
// - maxRetries: the maximum number of retries
// - retryDelay: the delay between retries
//
// Return:
// - *PipelineError: the error with retry configuration
func (e *PipelineError) WithRetryConfig(maxRetries int, retryDelay time.Duration) *PipelineError {
	e.MaxRetries = maxRetries
	e.RetryDelay = retryDelay
	return e
}

// WithProperty adds a property to the error
//
// Params:
// - key: the property key
// - value: the property value
//
// Return:
// - *PipelineError: the error with property added
func (e *PipelineError) WithProperty(key string, value interface{}) *PipelineError {
	if e.Properties == nil {
		e.Properties = make(map[string]interface{})
	}
	e.Properties[key] = value
	return e
}

// IsRecoverable checks if the error is recoverable
//
// Return:
// - bool: true if the error is recoverable, false otherwise
func (e *PipelineError) IsRecoverable() bool {
	return e.Recoverable
}

// IsRetryable checks if the error is retryable
//
// Return:
// - bool: true if the error is retryable, false otherwise
func (e *PipelineError) IsRetryable() bool {
	return e.Retryable && e.Context.RetryCount < e.MaxRetries
}

// ShouldRetry determines if the error should be retried
//
// Return:
// - bool: true if the error should be retried, false otherwise
func (e *PipelineError) ShouldRetry() bool {
	return e.IsRetryable() && e.Severity != ErrorSeverityCritical
}

// GetRetryDelay calculates the retry delay with backoff
//
// Params:
// - backoffType: the type of backoff strategy to use
//
// Return:
// - time.Duration: the calculated retry delay
func (e *PipelineError) GetRetryDelay(backoffType BackoffType) time.Duration {
	switch backoffType {
	case BackoffTypeFixed:
		return e.RetryDelay
	case BackoffTypeLinear:
		return utils.CalculateLinearBackoffDelay(e.RetryDelay, e.Context.RetryCount+1, time.Duration(constants.MaxRetryDelaySeconds)*time.Second)
	case BackoffTypeExponential:
		return utils.CalculateBackoffDelay(e.RetryDelay, e.Context.RetryCount+1, time.Duration(constants.MaxRetryDelaySeconds)*time.Second)
	case BackoffTypeFibonacci:
		return utils.CalculateFibonacciBackoffDelay(e.RetryDelay, e.Context.RetryCount+1, time.Duration(constants.MaxRetryDelaySeconds)*time.Second)
	case BackoffTypeJitter:
		baseDelay := utils.CalculateBackoffDelay(e.RetryDelay, e.Context.RetryCount+1, time.Duration(constants.MaxRetryDelaySeconds)*time.Second)
		return utils.AddJitter(baseDelay, 0.25)
	default:
		return e.RetryDelay
	}
}

// IncrementRetryCount increments the retry count
func (e *PipelineError) IncrementRetryCount() {
	e.Context.RetryCount++
}
