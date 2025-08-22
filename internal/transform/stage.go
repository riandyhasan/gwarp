package transform

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// DefaultTransformStage implements the Stage and TransformStage interfaces
type DefaultTransformStage struct {
	id              string
	name            string
	stageType       string
	config          *types.StageConfig
	engine          TransformationEngine
	registry        TransformerRegistry
	transformConfig *TransformationConfig
	status          types.StageStatus
	metadata        *types.StageMetadata
	progress        *types.StageProgress
	startTime       time.Time
	mutex           sync.RWMutex
}

// NewDefaultTransformStage creates a new transformation stage
//
// Params:
// - id: stage identifier
// - config: stage configuration containing transformation rules
//
// Return:
// - *DefaultTransformStage: the created transform stage
// - error: error if creation fails
func NewDefaultTransformStage(id string, config *types.StageConfig) (*DefaultTransformStage, error) {
	if config == nil {
		return nil, fmt.Errorf(constants.ErrorConfigRequired)
	}

	// Parse transformation configuration from stage config
	transformConfig, err := parseTransformationConfig(config.Config)
	if err != nil {
		return nil, fmt.Errorf("invalid transformation configuration: %w", err)
	}

	// Create transformer registry and engine
	registry := NewDefaultTransformerRegistry()
	engine := NewDefaultTransformationEngine(registry)

	stage := &DefaultTransformStage{
		id:              id,
		name:            config.Name,
		stageType:       "transform",
		config:          config,
		engine:          engine,
		registry:        registry,
		transformConfig: transformConfig,
		status:          types.StageStatusInitialized,
		metadata: &types.StageMetadata{
			ID:          id,
			Name:        config.Name,
			Type:        "transform",
			Description: "Data transformation stage",
			CreatedAt:   time.Now(),
			UpdatedAt:   time.Now(),
		},
		progress:  &types.StageProgress{},
		startTime: time.Now(),
	}

	return stage, nil
}

// Initialize initializes the transform stage
//
// Params:
// - ctx: context for cancellation
// - config: stage configuration
//
// Return:
// - error: error if initialization fails
func (s *DefaultTransformStage) Initialize(ctx context.Context, config *types.StageConfig) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.config = config
	s.status = types.StageStatusInitialized
	s.metadata.UpdatedAt = time.Now()

	// Initialize transformation engine
	if err := s.engine.Initialize(ctx, s.transformConfig); err != nil {
		return fmt.Errorf("failed to initialize transformation engine: %w", err)
	}

	return nil
}

// Start starts the transform stage
func (s *DefaultTransformStage) Start(ctx context.Context) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.status = types.StageStatusRunning
	s.metadata.UpdatedAt = time.Now()
	return nil
}

// Stop stops the transform stage
func (s *DefaultTransformStage) Stop(ctx context.Context) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.status = types.StageStatusStopped
	s.metadata.UpdatedAt = time.Now()
	return nil
}

// GetID returns the stage ID
func (s *DefaultTransformStage) GetID() string {
	return s.id
}

// GetType returns the stage type
func (s *DefaultTransformStage) GetType() string {
	return s.stageType
}

// GetStatus returns the stage status
func (s *DefaultTransformStage) GetStatus() types.StageStatus {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.status
}

// GetMetadata returns the stage metadata
func (s *DefaultTransformStage) GetMetadata() *types.StageMetadata {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.metadata
}

// GetConfig returns the stage configuration
func (s *DefaultTransformStage) GetConfig() *types.StageConfig {
	return s.config
}

// IsRunning returns whether the stage is running
func (s *DefaultTransformStage) IsRunning() bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.status == types.StageStatusRunning
}

// IsInitialized returns whether the stage is initialized
func (s *DefaultTransformStage) IsInitialized() bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.status != ""
}

// IsStopped returns whether the stage is stopped
func (s *DefaultTransformStage) IsStopped() bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.status == types.StageStatusStopped || s.status == types.StageStatusCompleted || s.status == types.StageStatusFailed
}

// HandleError handles an error during processing
func (s *DefaultTransformStage) HandleError(ctx context.Context, err error, batch *types.Batch) error {
	// Simple error handling - in real implementation this would use the error recovery system
	return err
}

// GetProgress returns the stage progress
func (s *DefaultTransformStage) GetProgress() *types.StageProgress {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.progress
}

// UpdateProgress updates the progress
func (s *DefaultTransformStage) UpdateProgress(recordCount int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.progress.ProcessedRecords += recordCount
	s.progress.LastProcessedAt = time.Now().Format(constants.TimeFormatRFC3339)
}

// Transform applies transformations to a batch
//
// Params:
// - ctx: context for cancellation
// - batch: the batch to transform
//
// Return:
// - *types.Batch: the transformed batch
// - error: error if transformation fails
func (s *DefaultTransformStage) Transform(ctx context.Context, batch *types.Batch) (*types.Batch, error) {
	if !s.IsRunning() {
		return nil, fmt.Errorf(constants.ErrorStageNotRunning)
	}

	if batch == nil {
		return nil, fmt.Errorf(constants.ErrorInvalidValue + ": batch cannot be nil")
	}

	// Execute transformations through the engine
	transformedBatch, err := s.engine.ExecuteTransformations(ctx, batch)
	if err != nil {
		return nil, s.HandleError(ctx, err, batch)
	}

	// Update progress
	s.UpdateProgress(int64(len(transformedBatch.Records)))

	return transformedBatch, nil
}

// GetTransformSchema calculates the output schema after transformations
//
// Params:
// - inputSchema: the input schema
//
// Return:
// - *types.Schema: the transformed schema
// - error: error if schema transformation fails
func (s *DefaultTransformStage) GetTransformSchema(inputSchema *types.Schema) (*types.Schema, error) {
	return s.engine.GetTransformSchema(inputSchema)
}

// Process processes a batch through the transformation stage (implements Stage interface)
//
// Params:
// - ctx: context for cancellation
// - batch: the batch to process
//
// Return:
// - []*types.Batch: array containing the transformed batch
// - error: error if processing fails
func (s *DefaultTransformStage) Process(ctx context.Context, batch *types.Batch) ([]*types.Batch, error) {
	transformedBatch, err := s.Transform(ctx, batch)
	if err != nil {
		return nil, err
	}

	return []*types.Batch{transformedBatch}, nil
}

// Interface method implementations
func (s *DefaultTransformStage) GetInputChannels() []string  { return s.config.Inputs }
func (s *DefaultTransformStage) GetOutputChannels() []string { return s.config.Outputs }

// SetStatus sets the stage status
func (s *DefaultTransformStage) SetStatus(status types.StageStatus) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.status = status
	s.metadata.UpdatedAt = time.Now()
	return nil
}

// SetProgress sets the stage progress
func (s *DefaultTransformStage) SetProgress(progress *types.StageProgress) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.progress = progress
	return nil
}

// SetProcessedRecords sets the processed records count
func (s *DefaultTransformStage) SetProcessedRecords(count int64) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.progress.ProcessedRecords = count
	return nil
}

// SetFailedRecords sets the failed records count
func (s *DefaultTransformStage) SetFailedRecords(count int64) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.progress.FailedRecords = count
	return nil
}

// SetOffset sets the offset for checkpoint recovery
func (s *DefaultTransformStage) SetOffset(offsetKey string, offsetValue interface{}) error {
	// Transform stages don't typically maintain offsets, but we implement for interface compliance
	return nil
}

// SetPartitionStatus sets the partition status for checkpoint recovery
func (s *DefaultTransformStage) SetPartitionStatus(partitionID string, status types.PartitionStatus) error {
	// Transform stages don't typically manage partitions, but we implement for interface compliance
	return nil
}

// GetTransformationMetrics returns transformation metrics
//
// Return:
// - *TransformationMetrics: current transformation metrics
func (s *DefaultTransformStage) GetTransformationMetrics() *TransformationMetrics {
	if engine, ok := s.engine.(*DefaultTransformationEngine); ok {
		return engine.GetMetrics()
	}
	return &TransformationMetrics{
		TransformationCounts: make(map[string]int64),
		ErrorCounts:          make(map[string]int64),
	}
}

// GetTransformers returns the configured transformers
//
// Return:
// - []Transformer: list of transformers
func (s *DefaultTransformStage) GetTransformers() []Transformer {
	return s.engine.GetTransformers()
}

// AddTransformer adds a transformer to the stage
//
// Params:
// - transformer: the transformer to add
//
// Return:
// - error: error if addition fails
func (s *DefaultTransformStage) AddTransformer(transformer Transformer) error {
	return s.engine.AddTransformer(transformer)
}

// RemoveTransformer removes a transformer by name
//
// Params:
// - name: the name of the transformer to remove
//
// Return:
// - error: error if removal fails
func (s *DefaultTransformStage) RemoveTransformer(name string) error {
	return s.engine.RemoveTransformer(name)
}

// parseTransformationConfig parses transformation configuration from stage config
//
// Params:
// - config: raw configuration map
//
// Return:
// - *TransformationConfig: parsed transformation configuration
// - error: error if parsing fails
func parseTransformationConfig(config map[string]interface{}) (*TransformationConfig, error) {
	// Check if transformations key exists
	if _, exists := config["transformations"]; !exists {
		return nil, fmt.Errorf(constants.ErrorMissingRequiredField + ": transformations")
	}

	// Convert to JSON and back to get proper type conversion
	jsonBytes, err := json.Marshal(config)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal config: %w", err)
	}

	var transformConfig TransformationConfig
	if err := json.Unmarshal(jsonBytes, &transformConfig); err != nil {
		return nil, fmt.Errorf("failed to unmarshal transformation config: %w", err)
	}

	// Set defaults
	if transformConfig.MaxWorkers <= 0 {
		transformConfig.MaxWorkers = constants.DefaultDaemonWorkers
	}

	// Enable all transformations by default if not specified
	for i := range transformConfig.Transformations {
		if transformConfig.Transformations[i].OnError == "" {
			transformConfig.Transformations[i].OnError = ErrorActionContinue
		}
	}

	return &transformConfig, nil
}

// ValidateTransformationConfig validates a transformation configuration
//
// Params:
// - config: the configuration to validate
//
// Return:
// - error: error if configuration is invalid
func ValidateTransformationConfig(config map[string]interface{}) error {
	transformConfig, err := parseTransformationConfig(config)
	if err != nil {
		return err
	}

	// Create a temporary engine to validate
	registry := NewDefaultTransformerRegistry()
	engine := NewDefaultTransformationEngine(registry)

	return engine.ValidateConfiguration(transformConfig)
}
