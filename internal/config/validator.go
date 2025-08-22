package config

import (
	"context"
	"fmt"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// Validation constants
const (
	MaxWorkersLimit  = constants.MaxDaemonWorkers
	MaxStageIDLength = 64
	MinStageIDLength = 0
)

// ConfigValidator validates pipeline configurations
type ConfigValidator struct{}

// NewConfigValidator creates a new config validator
//
// Return:
// - *ConfigValidator: the created validator
func NewConfigValidator() *ConfigValidator {
	return &ConfigValidator{}
}

// Validate validates a complete pipeline configuration
//
// Params:
// - ctx: the context for the operation
// - config: the pipeline configuration to validate
//
// Return:
// - error: any validation error
func (v *ConfigValidator) Validate(ctx context.Context, config *types.PipelineConfig) error {
	if config == nil {
		return fmt.Errorf("config is required")
	}

	if err := v.validatePipeline(&config.Pipeline); err != nil {
		return fmt.Errorf("pipeline validation failed: %w", err)
	}

	if err := v.validateStages(ctx, config.Pipeline.Stages); err != nil {
		return fmt.Errorf("stage validation failed: %w", err)
	}

	if err := v.validateDAG(config.Pipeline.Stages); err != nil {
		return fmt.Errorf("DAG validation failed: %w", err)
	}

	return nil
}

// ValidateStage validates a single stage configuration
//
// Params:
// - ctx: the context for the operation
// - stage: the stage configuration to validate
//
// Return:
// - error: any validation error
func (v *ConfigValidator) ValidateStage(ctx context.Context, stage *types.StageConfig) error {
	if stage == nil {
		return fmt.Errorf("stage is required")
	}

	return v.validateStageBasics(stage)
}

// DryRun performs a dry run validation without executing
//
// Params:
// - ctx: the context for the operation
// - config: the pipeline configuration to validate
//
// Return:
// - error: any validation error
func (v *ConfigValidator) DryRun(ctx context.Context, config *types.PipelineConfig) error {
	return v.Validate(ctx, config)
}

// validatePipeline validates pipeline-level configuration
//
// Params:
// - pipeline: the pipeline configuration to validate
//
// Return:
// - error: any validation error
func (v *ConfigValidator) validatePipeline(pipeline *types.Pipeline) error {
	if pipeline.ID == "" {
		return fmt.Errorf("pipeline ID is required")
	}

	if pipeline.Name == "" {
		return fmt.Errorf("pipeline name is required")
	}

	if len(pipeline.Stages) == 0 {
		return fmt.Errorf("at least one stage is required")
	}

	if err := v.validateBatchConfig(&pipeline.Batch); err != nil {
		return fmt.Errorf("batch config invalid: %w", err)
	}

	if err := v.validateParallelismConfig(&pipeline.Parallelism); err != nil {
		return fmt.Errorf("parallelism config invalid: %w", err)
	}

	if err := v.validateErrorHandlingConfig(&pipeline.ErrorHandling); err != nil {
		return fmt.Errorf("error handling config invalid: %w", err)
	}

	return nil
}

// validateStages validates all stages in the pipeline
//
// Params:
// - ctx: the context for the operation
// - stages: the stages to validate
//
// Return:
// - error: any validation error
func (v *ConfigValidator) validateStages(ctx context.Context, stages []types.StageConfig) error {
	stageIDs := make(map[string]bool)

	for i, stage := range stages {
		if err := v.ValidateStage(ctx, &stage); err != nil {
			return fmt.Errorf("stage %d (%s): %w", i, stage.ID, err)
		}

		if stageIDs[stage.ID] {
			return fmt.Errorf("duplicate stage ID: %s", stage.ID)
		}
		stageIDs[stage.ID] = true
	}

	return nil
}

// validateStageBasics validates basic stage configuration
//
// Params:
// - stage: the stage configuration to validate
//
// Return:
// - error: any validation error
func (v *ConfigValidator) validateStageBasics(stage *types.StageConfig) error {
	if stage.ID == "" {
		return fmt.Errorf("stage ID is required")
	}

	if stage.Type == "" {
		return fmt.Errorf("stage type is required")
	}

	if !v.isValidStageID(stage.ID) {
		return fmt.Errorf("invalid stage ID format: %s", stage.ID)
	}

	if stage.Config == nil {
		return fmt.Errorf("stage config is required")
	}

	return nil
}

// validateDAG validates the directed acyclic graph structure
//
// Params:
// - stages: the stages to validate
//
// Return:
// - error: any validation error
func (v *ConfigValidator) validateDAG(stages []types.StageConfig) error {
	stageMap := make(map[string]*types.StageConfig)
	for i := range stages {
		stageMap[stages[i].ID] = &stages[i]
	}

	if err := v.validateStageReferences(stages, stageMap); err != nil {
		return err
	}

	if err := v.detectCycles(stages, stageMap); err != nil {
		return err
	}

	if err := v.validateDAGStructure(stages); err != nil {
		return err
	}

	return nil
}

// validateStageReferences validates stage input/output references
//
// Params:
// - stages: the stages to validate
// - stageMap: the map of stage IDs to stage configs
//
// Return:
// - error: any validation error
func (v *ConfigValidator) validateStageReferences(stages []types.StageConfig, stageMap map[string]*types.StageConfig) error {
	for _, stage := range stages {
		for _, inputID := range stage.Inputs {
			if _, exists := stageMap[inputID]; !exists {
				return fmt.Errorf("stage %s references non-existent input stage: %s", stage.ID, inputID)
			}
		}

		for _, outputID := range stage.Outputs {
			if _, exists := stageMap[outputID]; !exists {
				return fmt.Errorf("stage %s references non-existent output stage: %s", stage.ID, outputID)
			}
		}
	}
	return nil
}

// detectCycles detects cycles in the pipeline DAG
//
// Params:
// - stages: the stages to check
// - stageMap: the map of stage IDs to stage configs
//
// Return:
// - error: any validation error
func (v *ConfigValidator) detectCycles(stages []types.StageConfig, stageMap map[string]*types.StageConfig) error {
	visited := make(map[string]bool)
	recStack := make(map[string]bool)

	for _, stage := range stages {
		if !visited[stage.ID] {
			if v.hasCycleDFS(stage.ID, stageMap, visited, recStack) {
				return fmt.Errorf("cycle detected in pipeline DAG involving stage: %s", stage.ID)
			}
		}
	}

	return nil
}

// hasCycleDFS performs depth-first search to detect cycles
//
// Params:
// - stageID: the current stage ID
// - stageMap: the map of stage IDs to stage configs
// - visited: map of visited nodes
// - recStack: map of nodes in recursion stack
//
// Return:
// - bool: true if a cycle is detected
func (v *ConfigValidator) hasCycleDFS(stageID string, stageMap map[string]*types.StageConfig, visited, recStack map[string]bool) bool {
	visited[stageID] = true
	recStack[stageID] = true

	stage := stageMap[stageID]
	for _, outputID := range stage.Outputs {
		if !visited[outputID] {
			if v.hasCycleDFS(outputID, stageMap, visited, recStack) {
				return true
			}
		} else if recStack[outputID] {
			return true
		}
	}

	recStack[stageID] = false
	return false
}

// validateDAGStructure validates the overall DAG structure
//
// Params:
// - stages: the stages to validate
//
// Return:
// - error: any validation error
func (v *ConfigValidator) validateDAGStructure(stages []types.StageConfig) error {
	sourceStages := 0
	sinkStages := 0

	for _, stage := range stages {
		if len(stage.Inputs) == 0 {
			sourceStages++
		}
		if len(stage.Outputs) == 0 {
			sinkStages++
		}
	}

	if sourceStages == 0 {
		return fmt.Errorf("pipeline must have at least one source stage (stage with no inputs)")
	}

	if sinkStages == 0 {
		return fmt.Errorf("pipeline must have at least one sink stage (stage with no outputs)")
	}

	return nil
}

// validateBatchConfig validates batch configuration
//
// Params:
// - config: the batch configuration to validate
//
// Return:
// - error: any validation error
func (v *ConfigValidator) validateBatchConfig(config *types.BatchConfig) error {
	if config.Size <= 0 {
		return fmt.Errorf("batch size must be positive")
	}

	if config.SizeMB <= 0 {
		return fmt.Errorf("batch size MB must be positive")
	}

	if config.TimeoutS <= 0 {
		return fmt.Errorf("batch timeout must be positive")
	}

	return nil
}

// validateParallelismConfig validates parallelism configuration
//
// Params:
// - config: the parallelism configuration to validate
//
// Return:
// - error: any validation error
func (v *ConfigValidator) validateParallelismConfig(config *types.ParallelismConfig) error {
	if config.Workers <= 0 {
		return fmt.Errorf("number of workers must be positive")
	}

	if config.MaxMemoryMB <= 0 {
		return fmt.Errorf("max memory MB must be positive")
	}

	if config.Workers > MaxWorkersLimit {
		return fmt.Errorf("number of workers cannot exceed %d", MaxWorkersLimit)
	}

	return nil
}

// validateErrorHandlingConfig validates error handling configuration
//
// Params:
// - config: the error handling configuration to validate
//
// Return:
// - error: any validation error
func (v *ConfigValidator) validateErrorHandlingConfig(config *types.ErrorHandlingConfig) error {
	if config.MaxRetries < 0 {
		return fmt.Errorf("max retries cannot be negative")
	}

	if config.RetryBackoffMS <= 0 {
		return fmt.Errorf("retry backoff must be positive")
	}

	if config.ErrorThresholdPercent < constants.MinErrorThresholdPercent || config.ErrorThresholdPercent > constants.MaxErrorThresholdPercent {
		return fmt.Errorf("error threshold percent must be between %.0f and %.0f", constants.MinErrorThresholdPercent, constants.MaxErrorThresholdPercent)
	}

	return nil
}

// isValidStageID validates stage ID format
//
// Params:
// - id: the stage ID to validate
//
// Return:
// - bool: true if the ID is valid
func (v *ConfigValidator) isValidStageID(id string) bool {
	if len(id) == MinStageIDLength || len(id) > MaxStageIDLength {
		return false
	}

	for i, char := range id {
		if i == 0 {
			if !((char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z')) {
				return false
			}
		} else {
			if !((char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z') ||
				(char >= '0' && char <= '9') || char == '-' || char == '_') {
				return false
			}
		}
	}

	return true
}
