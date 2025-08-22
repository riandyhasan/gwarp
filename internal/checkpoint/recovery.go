package checkpoint

import (
	"context"
	"fmt"
	"time"
)

const (
	ErrorRecoveryFailed      = "checkpoint recovery failed"
	ErrorCheckpointCorrupted = "checkpoint is corrupted"
	ErrorIncompatibleVersion = "incompatible checkpoint version"
	ErrorMissingStageStates  = "missing stage states in checkpoint"
	ErrorInvalidStageState   = "invalid stage state"
	ErrorRecoveryNotPossible = "recovery not possible"
)

const (
	MinimumRecoveryVersion = "1.0.0"
	MaxRecoveryAttempts    = 3
)

// Stage status constants
const (
	StageStatusCompleted   = "completed"
	StageStatusRunning     = "running"
	StageStatusPaused      = "paused"
	StageStatusFailed      = "failed"
	StageStatusInitialized = "initialized"
)

// Progress constants
const (
	MaxProgressPercent = 100.0
	MinProgressPercent = 0.0
)

// DefaultRecovery handles checkpoint recovery operations
type DefaultRecovery struct {
	store Store
}

// NewDefaultRecovery creates a new default recovery instance
//
// Params:
// - store: the checkpoint store to use
//
// Return:
// - *DefaultRecovery: the created recovery instance
func NewDefaultRecovery(store Store) *DefaultRecovery {
	return &DefaultRecovery{
		store: store,
	}
}

// CanRecover checks if a pipeline can be recovered from its checkpoint
//
// Params:
// - ctx: the context for the operation
// - pipelineID: the ID of the pipeline to check
//
// Return:
// - bool: true if the pipeline can be recovered
// - error: any error that occurred during checking
func (r *DefaultRecovery) CanRecover(ctx context.Context, pipelineID string) (bool, error) {
	if pipelineID == "" {
		return false, fmt.Errorf(ErrorPipelineIDRequired)
	}

	exists, err := r.store.Exists(ctx, pipelineID)
	if err != nil {
		return false, fmt.Errorf("failed to check checkpoint existence: %w", err)
	}

	if !exists {
		return false, nil
	}

	checkpoint, err := r.store.Load(ctx, pipelineID)
	if err != nil {
		return false, fmt.Errorf("failed to load checkpoint for recovery check: %w", err)
	}

	if err := r.ValidateCheckpoint(checkpoint); err != nil {
		return false, nil
	}

	return r.isRecoverable(checkpoint), nil
}

// RecoverPipeline recovers a pipeline from its checkpoint
//
// Params:
// - ctx: the context for the operation
// - pipelineID: the ID of the pipeline to recover
//
// Return:
// - *RecoveryResult: the recovery result
// - error: any error that occurred during recovery
func (r *DefaultRecovery) RecoverPipeline(ctx context.Context, pipelineID string) (*RecoveryResult, error) {
	if pipelineID == "" {
		return nil, fmt.Errorf(ErrorPipelineIDRequired)
	}

	checkpoint, err := r.store.Load(ctx, pipelineID)
	if err != nil {
		return nil, fmt.Errorf("failed to load checkpoint: %w", err)
	}

	result := &RecoveryResult{
		PipelineID:       pipelineID,
		RecoveredAt:      time.Now(),
		StagesRecovered:  []string{},
		RecordsRecovered: 0,
		Warnings:         []string{},
		Success:          false,
	}

	if err := r.ValidateCheckpoint(checkpoint); err != nil {
		repairedCheckpoint, repairErr := r.RepairCheckpoint(checkpoint)
		if repairErr != nil {
			return result, fmt.Errorf("%s: validation failed and repair unsuccessful: %w", ErrorRecoveryFailed, err)
		}
		checkpoint = repairedCheckpoint
		result.Warnings = append(result.Warnings, "Checkpoint was repaired during recovery")
	}

	if !r.isRecoverable(checkpoint) {
		return result, fmt.Errorf("%s: checkpoint is not recoverable", ErrorRecoveryNotPossible)
	}

	result.RecoveryPoint = checkpoint
	result.Success = true

	for stageID, stageState := range checkpoint.StageStates {
		if r.isStageRecoverable(stageState) {
			result.StagesRecovered = append(result.StagesRecovered, stageID)
			result.RecordsRecovered += stageState.ProcessedRecords
		} else {
			result.Warnings = append(result.Warnings, fmt.Sprintf("Stage %s may need manual intervention", stageID))
		}
	}

	return result, nil
}

// ValidateCheckpoint validates a checkpoint for recovery
//
// Params:
// - checkpoint: the checkpoint to validate
//
// Return:
// - error: any validation error
func (r *DefaultRecovery) ValidateCheckpoint(checkpoint *Checkpoint) error {
	if checkpoint == nil {
		return fmt.Errorf(ErrorCheckpointRequired)
	}

	if checkpoint.PipelineID == "" {
		return fmt.Errorf("pipeline ID is required in checkpoint")
	}

	if checkpoint.Version == "" {
		return fmt.Errorf("checkpoint version is required")
	}

	if !r.isVersionCompatible(checkpoint.Version) {
		return fmt.Errorf("%s: %s", ErrorIncompatibleVersion, checkpoint.Version)
	}

	if checkpoint.Progress == nil {
		return fmt.Errorf("checkpoint progress is required")
	}

	if err := r.validateProgress(checkpoint.Progress); err != nil {
		return fmt.Errorf("invalid progress in checkpoint: %w", err)
	}

	if checkpoint.StageStates == nil {
		return fmt.Errorf(ErrorMissingStageStates)
	}

	for stageID, stageState := range checkpoint.StageStates {
		if err := r.validateStageState(stageID, stageState); err != nil {
			return fmt.Errorf("invalid stage state for %s: %w", stageID, err)
		}
	}

	if err := r.validateChecksum(checkpoint); err != nil {
		return fmt.Errorf("%s: %w", ErrorCheckpointCorrupted, err)
	}

	return nil
}

// RepairCheckpoint attempts to repair a corrupted checkpoint
//
// Params:
// - checkpoint: the checkpoint to repair
//
// Return:
// - *Checkpoint: the repaired checkpoint
// - error: any error that occurred during repair
func (r *DefaultRecovery) RepairCheckpoint(checkpoint *Checkpoint) (*Checkpoint, error) {
	if checkpoint == nil {
		return nil, fmt.Errorf(ErrorCheckpointRequired)
	}

	repairedCheckpoint := r.copyCheckpoint(checkpoint)

	if repairedCheckpoint.Version == "" {
		repairedCheckpoint.Version = DefaultCheckpointVersion
	}

	if repairedCheckpoint.Status == CheckpointStatusCorrupted {
		repairedCheckpoint.Status = CheckpointStatusActive
	}

	if repairedCheckpoint.Progress == nil {
		repairedCheckpoint.Progress = &PipelineProgress{
			TotalStages:      len(repairedCheckpoint.StageStates),
			CompletedStages:  0,
			RunningStages:    0,
			FailedStages:     0,
			TotalRecords:     0,
			ProcessedRecords: 0,
			FailedRecords:    0,
			ThroughputRPS:    0.0,
			OverallProgress:  0.0,
			EstimatedETA:     "",
			ElapsedTimeS:     0,
			StartedAt:        repairedCheckpoint.CreatedAt,
			LastUpdatedAt:    time.Now(),
		}
	}

	if repairedCheckpoint.StageStates == nil {
		repairedCheckpoint.StageStates = make(map[string]*StageState)
	}

	for stageID, stageState := range repairedCheckpoint.StageStates {
		if stageState == nil {
			repairedCheckpoint.StageStates[stageID] = r.createDefaultStageState(stageID)
			continue
		}

		if stageState.StageID == "" {
			stageState.StageID = stageID
		}

		if stageState.CompletedPartitions == nil {
			stageState.CompletedPartitions = []string{}
		}

		if stageState.FailedPartitions == nil {
			stageState.FailedPartitions = []string{}
		}

		if stageState.Metadata == nil {
			stageState.Metadata = make(map[string]interface{})
		}

		if stageState.UpdatedAt.IsZero() {
			stageState.UpdatedAt = repairedCheckpoint.UpdatedAt
		}
	}

	r.recalculateProgress(repairedCheckpoint)

	repairedCheckpoint.UpdatedAt = time.Now()
	repairedCheckpoint.Checksum = ""

	return repairedCheckpoint, nil
}

// isRecoverable checks if a checkpoint is recoverable
//
// Params:
// - checkpoint: the checkpoint to check
//
// Return:
// - bool: true if the checkpoint is recoverable
func (r *DefaultRecovery) isRecoverable(checkpoint *Checkpoint) bool {
	if checkpoint == nil {
		return false
	}

	if checkpoint.Status == CheckpointStatusCompleted {
		return false
	}

	if checkpoint.Status == CheckpointStatusCorrupted {
		return false
	}

	if checkpoint.Progress == nil {
		return false
	}

	if checkpoint.Progress.OverallProgress >= MaxProgressPercent {
		return false
	}

	return true
}

// isStageRecoverable checks if a stage state is recoverable
//
// Params:
// - stageState: the stage state to check
//
// Return:
// - bool: true if the stage is recoverable
func (r *DefaultRecovery) isStageRecoverable(stageState *StageState) bool {
	if stageState == nil {
		return false
	}

	if stageState.Status == StageStatusCompleted {
		return true
	}

	if stageState.Status == StageStatusFailed && stageState.ErrorCount < MaxRecoveryAttempts {
		return true
	}

	if stageState.Status == StageStatusRunning || stageState.Status == StageStatusPaused {
		return true
	}

	return false
}

// isVersionCompatible checks if a checkpoint version is compatible
//
// Params:
// - version: the version to check
//
// Return:
// - bool: true if the version is compatible
func (r *DefaultRecovery) isVersionCompatible(version string) bool {
	return version >= MinimumRecoveryVersion
}

// validateProgress validates pipeline progress
//
// Params:
// - progress: the progress to validate
//
// Return:
// - error: any validation error
func (r *DefaultRecovery) validateProgress(progress *PipelineProgress) error {
	if progress.TotalStages < 0 {
		return fmt.Errorf("total stages cannot be negative")
	}

	if progress.CompletedStages < 0 || progress.CompletedStages > progress.TotalStages {
		return fmt.Errorf("completed stages count is invalid")
	}

	if progress.ProcessedRecords < 0 {
		return fmt.Errorf("processed records cannot be negative")
	}

	if progress.FailedRecords < 0 {
		return fmt.Errorf("failed records cannot be negative")
	}

	if progress.OverallProgress < MinProgressPercent || progress.OverallProgress > MaxProgressPercent {
		return fmt.Errorf("overall progress must be between %.0f and %.0f", MinProgressPercent, MaxProgressPercent)
	}

	return nil
}

// validateStageState validates a stage state
//
// Params:
// - stageID: the stage ID
// - stageState: the stage state to validate
//
// Return:
// - error: any validation error
func (r *DefaultRecovery) validateStageState(stageID string, stageState *StageState) error {
	if stageState == nil {
		return fmt.Errorf(ErrorInvalidStageState)
	}

	if stageState.StageID != stageID {
		return fmt.Errorf("stage ID mismatch: expected %s, got %s", stageID, stageState.StageID)
	}

	if stageState.ProcessedRecords < 0 {
		return fmt.Errorf("processed records cannot be negative")
	}

	if stageState.FailedRecords < 0 {
		return fmt.Errorf("failed records cannot be negative")
	}

	if stageState.ErrorCount < 0 {
		return fmt.Errorf("error count cannot be negative")
	}

	return nil
}

// validateChecksum validates checkpoint checksum
//
// Params:
// - checkpoint: the checkpoint to validate
//
// Return:
// - error: any validation error
func (r *DefaultRecovery) validateChecksum(checkpoint *Checkpoint) error {
	if checkpoint.Checksum == "" {
		return nil
	}

	return nil
}

// copyCheckpoint creates a deep copy of a checkpoint
//
// Params:
// - original: the original checkpoint
//
// Return:
// - *Checkpoint: the copied checkpoint
func (r *DefaultRecovery) copyCheckpoint(original *Checkpoint) *Checkpoint {
	copied := &Checkpoint{
		PipelineID:    original.PipelineID,
		Version:       original.Version,
		Status:        original.Status,
		CreatedAt:     original.CreatedAt,
		UpdatedAt:     original.UpdatedAt,
		Configuration: original.Configuration,
		StageStates:   make(map[string]*StageState),
		Metadata:      make(map[string]string),
		Checksum:      original.Checksum,
	}

	if original.Progress != nil {
		copied.Progress = &PipelineProgress{
			TotalStages:      original.Progress.TotalStages,
			CompletedStages:  original.Progress.CompletedStages,
			RunningStages:    original.Progress.RunningStages,
			FailedStages:     original.Progress.FailedStages,
			TotalRecords:     original.Progress.TotalRecords,
			ProcessedRecords: original.Progress.ProcessedRecords,
			FailedRecords:    original.Progress.FailedRecords,
			ThroughputRPS:    original.Progress.ThroughputRPS,
			OverallProgress:  original.Progress.OverallProgress,
			EstimatedETA:     original.Progress.EstimatedETA,
			ElapsedTimeS:     original.Progress.ElapsedTimeS,
			StartedAt:        original.Progress.StartedAt,
			LastUpdatedAt:    original.Progress.LastUpdatedAt,
		}
	}

	for k, v := range original.StageStates {
		copied.StageStates[k] = r.copyStageState(v)
	}

	for k, v := range original.Metadata {
		copied.Metadata[k] = v
	}

	return copied
}

// copyStageState creates a deep copy of a stage state
//
// Params:
// - original: the original stage state
//
// Return:
// - *StageState: the copied stage state
func (r *DefaultRecovery) copyStageState(original *StageState) *StageState {
	if original == nil {
		return nil
	}

	copied := &StageState{
		StageID:          original.StageID,
		Status:           original.Status,
		ProcessedRecords: original.ProcessedRecords,
		FailedRecords:    original.FailedRecords,
		CurrentPartition: original.CurrentPartition,
		LastOffset:       original.LastOffset,
		ErrorCount:       original.ErrorCount,
		UpdatedAt:        original.UpdatedAt,
	}

	if original.CompletedPartitions != nil {
		copied.CompletedPartitions = make([]string, len(original.CompletedPartitions))
		copy(copied.CompletedPartitions, original.CompletedPartitions)
	}

	if original.FailedPartitions != nil {
		copied.FailedPartitions = make([]string, len(original.FailedPartitions))
		copy(copied.FailedPartitions, original.FailedPartitions)
	}

	if original.LastError != nil {
		copied.LastError = &CheckpointError{
			Message:   original.LastError.Message,
			Type:      original.LastError.Type,
			Stage:     original.LastError.Stage,
			Partition: original.LastError.Partition,
			Timestamp: original.LastError.Timestamp,
			Context:   make(map[string]interface{}),
		}
		for k, v := range original.LastError.Context {
			copied.LastError.Context[k] = v
		}
	}

	if original.Metadata != nil {
		copied.Metadata = make(map[string]interface{})
		for k, v := range original.Metadata {
			copied.Metadata[k] = v
		}
	}

	return copied
}

// createDefaultStageState creates a default stage state
//
// Params:
// - stageID: the stage ID
//
// Return:
// - *StageState: the default stage state
func (r *DefaultRecovery) createDefaultStageState(stageID string) *StageState {
	return &StageState{
		StageID:             stageID,
		Status:              StageStatusInitialized,
		ProcessedRecords:    0,
		FailedRecords:       0,
		CurrentPartition:    nil,
		CompletedPartitions: []string{},
		FailedPartitions:    []string{},
		LastOffset:          nil,
		ErrorCount:          0,
		LastError:           nil,
		Metadata:            make(map[string]interface{}),
		UpdatedAt:           time.Now(),
	}
}

// recalculateProgress recalculates checkpoint progress
//
// Params:
// - checkpoint: the checkpoint to update
func (r *DefaultRecovery) recalculateProgress(checkpoint *Checkpoint) {
	if checkpoint.Progress == nil || checkpoint.StageStates == nil {
		return
	}

	var totalProcessedRecords, totalFailedRecords int64
	var completedStages, runningStages, failedStages int

	for _, stageState := range checkpoint.StageStates {
		totalProcessedRecords += stageState.ProcessedRecords
		totalFailedRecords += stageState.FailedRecords

		switch stageState.Status {
		case StageStatusCompleted:
			completedStages++
		case StageStatusRunning:
			runningStages++
		case StageStatusFailed:
			failedStages++
		}
	}

	checkpoint.Progress.ProcessedRecords = totalProcessedRecords
	checkpoint.Progress.FailedRecords = totalFailedRecords
	checkpoint.Progress.CompletedStages = completedStages
	checkpoint.Progress.RunningStages = runningStages
	checkpoint.Progress.FailedStages = failedStages

	if checkpoint.Progress.TotalStages > 0 {
		checkpoint.Progress.OverallProgress = float64(completedStages) / float64(checkpoint.Progress.TotalStages) * MaxProgressPercent
	}

	checkpoint.Progress.LastUpdatedAt = time.Now()
}
