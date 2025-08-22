package stage

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/internal/errors"
	"github.com/riandyhasan/gwarp/internal/utils"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// BaseStage provides common functionality for all stages
type BaseStage struct {
	id             string
	stageType      string
	config         *types.StageConfig
	status         types.StageStatus
	metadata       *types.StageMetadata
	progress       *types.StageProgress
	inputChannels  []string
	outputChannels []string
	startTime      time.Time
	mutex          sync.RWMutex

	// Error recovery system
	errorHandler *errors.ErrorHandlerChain
	retryManager *errors.RetryManager
}

// NewBaseStage creates a new base stage
//
// Params:
// - id: the unique identifier for the stage
// - stageType: the type of stage
//
// Return:
// - *BaseStage: the created base stage
func NewBaseStage(id, stageType string) *BaseStage {
	return &BaseStage{
		id:        id,
		stageType: stageType,
		status:    types.StageStatusInitialized,
		metadata: &types.StageMetadata{
			CreatedAt: time.Now(),
			UpdatedAt: time.Now(),
		},
		progress: &types.StageProgress{},
	}
}

// Initialize initializes the stage with configuration
//
// Params:
// - ctx: the context for the operation
// - config: the stage configuration
//
// Return:
// - error: any error that occurred during initialization
func (s *BaseStage) Initialize(ctx context.Context, config *types.StageConfig) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.config = config
	s.status = types.StageStatusInitialized
	s.startTime = time.Now()

	// Initialize error recovery system
	s.initializeErrorRecovery()

	return nil
}

// initializeErrorRecovery sets up the error recovery system
func (s *BaseStage) initializeErrorRecovery() {
	// Create error handler chain
	s.errorHandler = errors.NewErrorHandlerChain()

	// Add retry handler
	retryHandler := errors.NewRetryHandler(
		constants.DefaultRetryAttempts,
		time.Duration(constants.DefaultRetryDelaySeconds)*time.Second,
		errors.BackoffTypeExponential,
	)
	s.errorHandler.AddHandler(retryHandler)

	// Add circuit breaker handler
	circuitBreaker := errors.NewCircuitBreakerHandler(
		constants.DefaultFailureThreshold,
		time.Duration(constants.DefaultCircuitBreakerTimeoutSeconds)*time.Second,
	)
	s.errorHandler.AddHandler(circuitBreaker)

	// Add threshold handler
	thresholdHandler := errors.NewThresholdHandler()
	thresholdHandler.AddThreshold(errors.ErrorTypeConnection, &errors.ErrorThreshold{
		MaxErrorsPerMinute:   constants.DefaultConsecutiveErrors,
		MaxErrorPercentage:   constants.DefaultErrorThresholdPercent,
		MaxConsecutiveErrors: constants.DefaultConsecutiveErrors,
		TimeWindow:           time.Duration(constants.DefaultErrorWindowSeconds) * time.Second,
	})
	s.errorHandler.AddHandler(thresholdHandler)

	// Create retry manager with default policies
	s.retryManager = errors.NewRetryManager()
	defaultPolicies := errors.DefaultRetryPolicies()
	for name, policy := range defaultPolicies {
		s.retryManager.AddPolicy(name, policy)
	}
}

// Start starts the stage execution
//
// Params:
// - ctx: the context for the operation
//
// Return:
// - error: any error that occurred during startup
func (s *BaseStage) Start(ctx context.Context) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.status != types.StageStatusInitialized {
		return fmt.Errorf(constants.ErrorInvalidStageTransition)
	}

	s.status = types.StageStatusRunning
	s.startTime = time.Now()
	s.progress.StartTime = s.startTime.Format(constants.TimeFormatRFC3339)

	return nil
}

// Stop stops the stage execution
//
// Params:
// - ctx: the context for the operation
//
// Return:
// - error: any error that occurred during shutdown
func (s *BaseStage) Stop(ctx context.Context) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.status != types.StageStatusRunning {
		return fmt.Errorf(constants.ErrorInvalidStageTransition)
	}

	s.status = types.StageStatusStopped
	s.metadata.UpdatedAt = time.Now()

	return nil
}

// Process processes a batch of data
//
// Params:
// - ctx: the context for the operation
// - batch: the batch to process
//
// Return:
// - []*types.Batch: the output batches
// - error: any error that occurred during processing
func (s *BaseStage) Process(ctx context.Context, batch *types.Batch) ([]*types.Batch, error) {
	return nil, fmt.Errorf("process method must be implemented by concrete stage")
}

// GetID returns the stage ID
//
// Return:
// - string: the stage ID
func (s *BaseStage) GetID() string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.id
}

// GetType returns the stage type
//
// Return:
// - string: the stage type
func (s *BaseStage) GetType() string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.stageType
}

// GetStatus returns the current status of the stage
//
// Return:
// - types.StageStatus: the current status
func (s *BaseStage) GetStatus() types.StageStatus {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.status
}

// GetMetadata returns the stage metadata
//
// Return:
// - *types.StageMetadata: the stage metadata
func (s *BaseStage) GetMetadata() *types.StageMetadata {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.metadata
}

// GetInputChannels returns the input channels
//
// Return:
// - []string: the input channels
func (s *BaseStage) GetInputChannels() []string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.inputChannels
}

// GetOutputChannels returns the output channels
//
// Return:
// - []string: the output channels
func (s *BaseStage) GetOutputChannels() []string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.outputChannels
}

// HandleError handles errors with the error recovery system
//
// Params:
// - ctx: the context for the operation
// - err: the error to handle
// - batch: the batch that caused the error (optional)
//
// Return:
// - error: the processed error
func (s *BaseStage) HandleError(ctx context.Context, err error, batch *types.Batch) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	// Convert to PipelineError if needed
	var pipelineErr *errors.PipelineError
	if pe, ok := err.(*errors.PipelineError); ok {
		pipelineErr = pe
	} else {
		// Classify the error based on its content
		errType := s.classifyError(err)
		severity := s.determineSeverity(err)
		pipelineErr = errors.NewPipelineError(errType, severity, err.Error(), err)
	}

	// Add context to the error
	if batch != nil {
		pipelineErr.WithContext(&errors.ErrorContext{
			StageID:   s.id,
			BatchID:   batch.ID,
			Operation: "batch_processing",
			Resource:  s.stageType,
			Timestamp: time.Now(),
		})
	}

	// Try to recover using the error handler chain
	if s.errorHandler != nil {
		result, _ := s.errorHandler.Handle(ctx, pipelineErr)
		if result.Success {
			// Error was handled successfully
			s.progress.FailedBatches++
			if batch != nil {
				s.progress.FailedRecords += int64(batch.Size)
			}
			return nil // Error was handled, don't propagate
		}
	}

	// If error couldn't be handled, update progress and return
	s.progress.FailedBatches++
	if batch != nil {
		s.progress.FailedRecords += int64(batch.Size)
	}

	return pipelineErr
}

// classifyError attempts to classify an error based on its content
//
// Params:
// - err: the error to classify
//
// Return:
// - errors.ErrorType: the classified error type
func (s *BaseStage) classifyError(err error) errors.ErrorType {
	errStr := err.Error()

	switch {
	case utils.ContainsIgnoreCase(errStr, "connection") || utils.ContainsIgnoreCase(errStr, "connect"):
		return errors.ErrorTypeConnection
	case utils.ContainsIgnoreCase(errStr, "timeout") || utils.ContainsIgnoreCase(errStr, "deadline"):
		return errors.ErrorTypeTimeout
	case utils.ContainsIgnoreCase(errStr, "validation") || utils.ContainsIgnoreCase(errStr, "invalid"):
		return errors.ErrorTypeValidation
	case utils.ContainsIgnoreCase(errStr, "authentication") || utils.ContainsIgnoreCase(errStr, "auth"):
		return errors.ErrorTypeAuthentication
	case utils.ContainsIgnoreCase(errStr, "authorization") || utils.ContainsIgnoreCase(errStr, "permission"):
		return errors.ErrorTypeAuthorization
	case utils.ContainsIgnoreCase(errStr, "rate limit") || utils.ContainsIgnoreCase(errStr, "throttle"):
		return errors.ErrorTypeRateLimit
	case utils.ContainsIgnoreCase(errStr, "network") || utils.ContainsIgnoreCase(errStr, "dns"):
		return errors.ErrorTypeNetwork
	case utils.ContainsIgnoreCase(errStr, "resource") || utils.ContainsIgnoreCase(errStr, "memory") || utils.ContainsIgnoreCase(errStr, "disk"):
		return errors.ErrorTypeResourceLimit
	default:
		return errors.ErrorTypeUnknown
	}
}

// determineSeverity determines the severity of an error
//
// Params:
// - err: the error to analyze
//
// Return:
// - errors.ErrorSeverity: the determined severity
func (s *BaseStage) determineSeverity(err error) errors.ErrorSeverity {
	errStr := err.Error()

	switch {
	case utils.ContainsIgnoreCase(errStr, "authentication") || utils.ContainsIgnoreCase(errStr, "authorization"):
		return errors.ErrorSeverityCritical
	case utils.ContainsIgnoreCase(errStr, "connection") || utils.ContainsIgnoreCase(errStr, "timeout"):
		return errors.ErrorSeverityHigh
	case utils.ContainsIgnoreCase(errStr, "validation") || utils.ContainsIgnoreCase(errStr, "rate limit"):
		return errors.ErrorSeverityMedium
	default:
		return errors.ErrorSeverityLow
	}
}

// GetProgress returns the current progress of the stage
//
// Return:
// - *types.StageProgress: the current progress
func (s *BaseStage) GetProgress() *types.StageProgress {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.progress
}

// GetConfig returns the stage configuration
//
// Return:
// - *types.StageConfig: the stage configuration
func (s *BaseStage) GetConfig() *types.StageConfig {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.config
}

// IsInitialized checks if the stage is initialized
//
// Return:
// - bool: true if the stage is initialized, false otherwise
func (s *BaseStage) IsInitialized() bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.status != types.StageStatusInitialized
}

// IsRunning checks if the stage is running
//
// Return:
// - bool: true if the stage is running, false otherwise
func (s *BaseStage) IsRunning() bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.status == types.StageStatusRunning
}

// IsStopped checks if the stage is stopped
//
// Return:
// - bool: true if the stage is stopped, false otherwise
func (s *BaseStage) IsStopped() bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.status == types.StageStatusStopped || s.status == types.StageStatusCompleted || s.status == types.StageStatusFailed
}

// UpdateProgress updates the progress of the stage
//
// Params:
// - processedRecords: the number of records processed
func (s *BaseStage) UpdateProgress(processedRecords int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.progress.ProcessedBatches++
	s.progress.ProcessedRecords += processedRecords
	s.progress.LastProcessedAt = time.Now().Format(constants.TimeFormatRFC3339)

	if !s.startTime.IsZero() {
		elapsed := time.Since(s.startTime).Seconds()
		if elapsed > 0 {
			s.progress.ThroughputRPS = float64(s.progress.ProcessedRecords) / elapsed
		}
	}
}

// SetStatus sets the status of the stage
//
// Params:
// - status: the new status
//
// Return:
// - error: any error that occurred during status setting
func (s *BaseStage) SetStatus(status types.StageStatus) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.status = status
	return nil
}

// SetMemoryUsage sets the memory usage of the stage
//
// Params:
// - memoryMB: the memory usage in MB
func (s *BaseStage) SetMemoryUsage(memoryMB float64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.progress.MemoryUsageMB = memoryMB
}

// GetUptime returns the uptime of the stage
//
// Return:
// - time.Duration: the uptime duration
func (s *BaseStage) GetUptime() time.Duration {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	if s.startTime.IsZero() {
		return 0
	}
	return time.Since(s.startTime)
}

// AddTag adds a tag to the stage
//
// Params:
// - tag: the tag to add
func (s *BaseStage) AddTag(tag string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.metadata.Tags == nil {
		s.metadata.Tags = []string{}
	}
	s.metadata.Tags = append(s.metadata.Tags, tag)
}

// SetProperty sets a property on the stage
//
// Params:
// - key: the property key
// - value: the property value
func (s *BaseStage) SetProperty(key, value string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.metadata.Properties == nil {
		s.metadata.Properties = make(map[string]string)
	}
	s.metadata.Properties[key] = value
}

// GetProperty gets a property from the stage
//
// Params:
// - key: the property key
//
// Return:
// - string: the property value
// - bool: true if the property exists, false otherwise
func (s *BaseStage) GetProperty(key string) (string, bool) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	if s.metadata.Properties == nil {
		return "", false
	}
	value, exists := s.metadata.Properties[key]
	return value, exists
}

// ValidateTransition validates if a status transition is valid
//
// Params:
// - newStatus: the new status to transition to
//
// Return:
// - error: any error that occurred during validation
func (s *BaseStage) ValidateTransition(newStatus types.StageStatus) error {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	switch s.status {
	case types.StageStatusInitialized:
		if newStatus != types.StageStatusRunning {
			return fmt.Errorf(constants.ErrorInvalidStageTransition)
		}
	case types.StageStatusRunning:
		if newStatus != types.StageStatusCompleted && newStatus != types.StageStatusFailed && newStatus != types.StageStatusStopped {
			return fmt.Errorf(constants.ErrorInvalidStageTransition)
		}
	case types.StageStatusCompleted, types.StageStatusFailed, types.StageStatusStopped:
		return fmt.Errorf(constants.ErrorInvalidStageTransition)
	}

	return nil
}

// SetProgress sets the progress of the stage (for checkpoint restoration)
func (s *BaseStage) SetProgress(progress *types.StageProgress) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if progress != nil {
		s.progress = progress
	}
	return nil
}

// SetProcessedRecords sets the processed records count (for checkpoint restoration)
func (s *BaseStage) SetProcessedRecords(count int64) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.progress.ProcessedRecords = count
	return nil
}

// SetFailedRecords sets the failed records count (for checkpoint restoration)
func (s *BaseStage) SetFailedRecords(count int64) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.progress.FailedRecords = count
	return nil
}

// SetOffset sets an offset (for checkpoint restoration)
func (s *BaseStage) SetOffset(offsetKey string, offsetValue interface{}) error {
	// This is a base implementation - concrete stages should override this
	// to handle specific offset types
	return nil
}

// SetPartitionStatus sets the status of a partition (for checkpoint restoration)
func (s *BaseStage) SetPartitionStatus(partitionID string, status types.PartitionStatus) error {
	// This is a base implementation - concrete stages should override this
	// to handle partition status updates
	return nil
}
