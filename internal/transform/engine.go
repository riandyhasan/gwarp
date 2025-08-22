package transform

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// DefaultTransformationEngine provides the default implementation of the transformation engine
type DefaultTransformationEngine struct {
	config       *TransformationConfig
	transformers []Transformer
	registry     TransformerRegistry
	metrics      *TransformationMetrics
	mutex        sync.RWMutex
}

// NewDefaultTransformationEngine creates a new transformation engine
//
// Params:
// - registry: transformer registry for creating transformers
//
// Return:
// - *DefaultTransformationEngine: the created transformation engine
func NewDefaultTransformationEngine(registry TransformerRegistry) *DefaultTransformationEngine {
	return &DefaultTransformationEngine{
		registry:     registry,
		transformers: make([]Transformer, 0),
		metrics: &TransformationMetrics{
			TransformationCounts: make(map[string]int64),
			ErrorCounts:          make(map[string]int64),
		},
	}
}

// Initialize initializes the transformation engine with configuration
//
// Params:
// - ctx: context for cancellation
// - config: transformation configuration
//
// Return:
// - error: error if initialization fails
func (e *DefaultTransformationEngine) Initialize(ctx context.Context, config *TransformationConfig) error {
	e.mutex.Lock()
	defer e.mutex.Unlock()

	if config == nil {
		return fmt.Errorf(constants.ErrorConfigRequired)
	}

	if err := e.ValidateConfiguration(config); err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}

	e.config = config
	e.transformers = make([]Transformer, 0, len(config.Transformations))

	// Create transformers from configuration
	for _, rule := range config.Transformations {
		if !rule.Enabled {
			continue
		}

		transformer, err := e.registry.CreateTransformer(rule.Type, rule.Config)
		if err != nil {
			return fmt.Errorf("failed to create transformer %s: %w", rule.Type, err)
		}

		// Validate transformer configuration
		if err := transformer.Validate(ctx, rule.Config); err != nil {
			return fmt.Errorf("invalid transformer configuration for %s: %w", rule.Type, err)
		}

		e.transformers = append(e.transformers, transformer)
	}

	return nil
}

// ExecuteTransformations applies all configured transformations to a batch
//
// Params:
// - ctx: context for cancellation
// - batch: the batch to transform
//
// Return:
// - *types.Batch: the transformed batch
// - error: error if transformation fails
func (e *DefaultTransformationEngine) ExecuteTransformations(ctx context.Context, batch *types.Batch) (*types.Batch, error) {
	if batch == nil {
		return nil, fmt.Errorf(constants.ErrorInvalidValue + ": batch cannot be nil")
	}

	e.mutex.RLock()
	config := e.config
	transformers := e.transformers
	e.mutex.RUnlock()

	if config == nil {
		return batch, nil // No configuration, return original batch
	}

	startTime := time.Now()
	defer func() {
		duration := time.Since(startTime)
		e.updateMetrics(duration, int64(len(batch.Records)))
	}()

	// Create result batch
	resultBatch := &types.Batch{
		ID:          batch.ID,
		PartitionID: batch.PartitionID,
		StageID:     batch.StageID,
		Schema:      batch.Schema,
		Records:     make([]map[string]interface{}, 0, len(batch.Records)),
		Size:        batch.Size,
		SizeBytes:   batch.SizeBytes,
		CreatedAt:   batch.CreatedAt,
		StartedAt:   batch.StartedAt,
		CompletedAt: batch.CompletedAt,
		Errors:      make([]*types.BatchError, 0),
		RetryCount:  batch.RetryCount,
		Properties:  batch.Properties,
	}

	// Transform each record
	for recordIndex, record := range batch.Records {
		transformedRecord, err := e.transformRecord(ctx, record, transformers, recordIndex)
		if err != nil {
			if config.ContinueOnError {
				// Add error to batch and continue with original record
				batchError := &types.BatchError{
					RecordIndex: recordIndex,
					Message:     err.Error(),
					ErrorType:   "transformation_error",
					Timestamp:   time.Now(),
					Retryable:   false,
					Stage:       "transform",
					Operation:   "record_transformation",
				}
				resultBatch.Errors = append(resultBatch.Errors, batchError)
				resultBatch.Records = append(resultBatch.Records, record)

				e.mutex.Lock()
				e.metrics.ErrorRecords++
				e.metrics.ErrorCounts["transformation_error"]++
				e.mutex.Unlock()
			} else {
				return nil, fmt.Errorf("transformation failed for record %d: %w", recordIndex, err)
			}
		} else {
			resultBatch.Records = append(resultBatch.Records, transformedRecord)

			e.mutex.Lock()
			e.metrics.TransformedRecords++
			e.mutex.Unlock()
		}
	}

	resultBatch.Size = len(resultBatch.Records)
	return resultBatch, nil
}

// GetTransformSchema calculates the output schema after all transformations
//
// Params:
// - inputSchema: the input schema
//
// Return:
// - *types.Schema: the transformed schema
// - error: error if schema transformation fails
func (e *DefaultTransformationEngine) GetTransformSchema(inputSchema *types.Schema) (*types.Schema, error) {
	e.mutex.RLock()
	transformers := e.transformers
	e.mutex.RUnlock()

	if inputSchema == nil {
		return nil, nil
	}

	currentSchema := inputSchema
	for _, transformer := range transformers {
		transformedSchema, err := transformer.TransformSchema(currentSchema)
		if err != nil {
			return nil, fmt.Errorf("schema transformation failed for %s: %w", transformer.GetName(), err)
		}
		currentSchema = transformedSchema
	}

	return currentSchema, nil
}

// AddTransformer adds a transformer to the engine
//
// Params:
// - transformer: the transformer to add
//
// Return:
// - error: error if addition fails
func (e *DefaultTransformationEngine) AddTransformer(transformer Transformer) error {
	if transformer == nil {
		return fmt.Errorf(constants.ErrorInvalidValue + ": transformer cannot be nil")
	}

	e.mutex.Lock()
	defer e.mutex.Unlock()

	e.transformers = append(e.transformers, transformer)
	return nil
}

// RemoveTransformer removes a transformer by name
//
// Params:
// - name: the name of the transformer to remove
//
// Return:
// - error: error if removal fails
func (e *DefaultTransformationEngine) RemoveTransformer(name string) error {
	e.mutex.Lock()
	defer e.mutex.Unlock()

	for i, transformer := range e.transformers {
		if transformer.GetName() == name {
			e.transformers = append(e.transformers[:i], e.transformers[i+1:]...)
			return nil
		}
	}

	return fmt.Errorf("transformer not found: %s", name)
}

// GetTransformers returns all configured transformers
//
// Return:
// - []Transformer: list of transformers
func (e *DefaultTransformationEngine) GetTransformers() []Transformer {
	e.mutex.RLock()
	defer e.mutex.RUnlock()

	transformers := make([]Transformer, len(e.transformers))
	copy(transformers, e.transformers)
	return transformers
}

// ValidateConfiguration validates the transformation configuration
//
// Params:
// - config: the configuration to validate
//
// Return:
// - error: error if configuration is invalid
func (e *DefaultTransformationEngine) ValidateConfiguration(config *TransformationConfig) error {
	if config == nil {
		return fmt.Errorf(constants.ErrorConfigRequired)
	}

	if len(config.Transformations) == 0 {
		return fmt.Errorf("at least one transformation must be configured")
	}

	// Validate max workers
	if config.MaxWorkers < 0 {
		return fmt.Errorf("max_workers cannot be negative")
	}
	if config.MaxWorkers > constants.MaxDaemonWorkers {
		return fmt.Errorf("max_workers cannot exceed %d", constants.MaxDaemonWorkers)
	}

	// Validate transformation rules
	for i, rule := range config.Transformations {
		if err := e.validateTransformationRule(rule, i); err != nil {
			return fmt.Errorf("invalid transformation rule at index %d: %w", i, err)
		}
	}

	return nil
}

// GetMetrics returns transformation metrics
//
// Return:
// - *TransformationMetrics: current metrics
func (e *DefaultTransformationEngine) GetMetrics() *TransformationMetrics {
	e.mutex.RLock()
	defer e.mutex.RUnlock()

	// Return a copy to avoid race conditions
	metrics := *e.metrics
	metrics.TransformationCounts = make(map[string]int64)
	metrics.ErrorCounts = make(map[string]int64)

	for k, v := range e.metrics.TransformationCounts {
		metrics.TransformationCounts[k] = v
	}
	for k, v := range e.metrics.ErrorCounts {
		metrics.ErrorCounts[k] = v
	}

	return &metrics
}

// transformRecord applies all transformations to a single record
func (e *DefaultTransformationEngine) transformRecord(ctx context.Context, record map[string]interface{}, transformers []Transformer, recordIndex int) (map[string]interface{}, error) {
	currentRecord := record

	for _, transformer := range transformers {
		transformedRecord, err := transformer.Transform(ctx, currentRecord)
		if err != nil {
			return nil, fmt.Errorf("transformer %s failed: %w", transformer.GetName(), err)
		}

		currentRecord = transformedRecord

		// Update transformation counts
		e.mutex.Lock()
		e.metrics.TransformationCounts[transformer.GetName()]++
		e.mutex.Unlock()
	}

	return currentRecord, nil
}

// validateTransformationRule validates a single transformation rule
func (e *DefaultTransformationEngine) validateTransformationRule(rule TransformationRule, index int) error {
	if rule.Type == "" {
		return fmt.Errorf("transformation type is required")
	}

	if !e.registry.IsTypeSupported(rule.Type) {
		return fmt.Errorf("unsupported transformation type: %s", rule.Type)
	}

	// Validate error action
	switch rule.OnError {
	case ErrorActionSkip, ErrorActionContinue, ErrorActionFail, ErrorActionDefault, "":
		// Valid error actions (empty string defaults to continue)
	default:
		return fmt.Errorf("invalid error action: %s", rule.OnError)
	}

	return nil
}

// updateMetrics updates transformation metrics
func (e *DefaultTransformationEngine) updateMetrics(duration time.Duration, recordCount int64) {
	e.mutex.Lock()
	defer e.mutex.Unlock()

	e.metrics.TotalRecords += recordCount

	// Update average processing time
	if e.metrics.TotalRecords > 0 {
		totalTime := e.metrics.AverageProcessingTimeMS * float64(e.metrics.TotalRecords-recordCount)
		totalTime += duration.Seconds() * 1000 // Convert to milliseconds
		e.metrics.AverageProcessingTimeMS = totalTime / float64(e.metrics.TotalRecords)
	}
}
