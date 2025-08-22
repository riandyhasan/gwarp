package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/riandyhasan/gwarp/internal/checkpoint"
	"github.com/riandyhasan/gwarp/internal/config"
	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/internal/pipeline"
	"github.com/riandyhasan/gwarp/internal/stage"
	"github.com/riandyhasan/gwarp/pkg/types"
	"github.com/spf13/cobra"
)

const (
	FlagForce = "force"
	FlagReset = "reset"
)

type ResumeCommand struct {
	configManager     *config.Manager
	pipelineEngine    pipeline.Engine
	checkpointManager checkpoint.Manager
	force             bool
	reset             bool
}

func NewResumeCommand() *cobra.Command {
	var force bool
	var reset bool

	cmd := &cobra.Command{
		Use:   "resume [PIPELINE_ID]",
		Short: "Resume a failed or paused pipeline",
		Long: `Resume a pipeline from its last checkpoint.

This command loads the checkpoint for the specified pipeline and resumes
execution from where it left off. It validates the checkpoint integrity
and ensures the pipeline can be safely resumed.

Examples:
  # Resume a specific pipeline
  gwarp resume my-pipeline-001

  # Force resume even if checkpoint appears corrupted
  gwarp resume my-pipeline-001 --force

  # Reset checkpoint and restart from beginning
  gwarp resume my-pipeline-001 --reset

  # Resume in daemon mode
  gwarp resume my-pipeline-001 --daemon`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runResume(args, force, reset)
		},
	}

	cmd.Flags().BoolVar(&force, FlagForce, false,
		"Force resume even if checkpoint validation fails")
	cmd.Flags().BoolVar(&reset, FlagReset, false,
		"Reset checkpoint and restart pipeline from beginning")

	return cmd
}

func runResume(args []string, force, reset bool) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	setupSignalHandler(cancel)

	pipelineID := args[0]
	if pipelineID == "" {
		return errors.New(constants.ErrorPipelineIDRequired)
	}

	flags := GetGlobalFlags()

	resumeCmd, err := setupResumeCommand()
	if err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorSetupFailed, err)
	}

	resumeCmd.force = force
	resumeCmd.reset = reset

	if flags.Verbose {
		fmt.Printf(constants.MessageResumingPipeline+"\n", pipelineID)
	}

	return resumeCmd.resume(ctx, pipelineID, flags)
}

func setupResumeCommand() (*ResumeCommand, error) {
	configManager, err := config.NewDefaultManager()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", constants.ErrorConfigManagerFailed, err)
	}

	connectorRegistry := connectors.NewRegistry()
	if err := registerConnectors(connectorRegistry); err != nil {
		return nil, fmt.Errorf("%s: %w", constants.ErrorConnectorRegistryFailed, err)
	}

	stageFactory := stage.NewStageFactory()
	stageManager, err := stage.NewStageManager(stageFactory, connectorRegistry)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", constants.ErrorStageManagerFailed, err)
	}

	scheduler := pipeline.NewDefaultScheduler()
	executor := pipeline.NewDefaultExecutor()

	pipelineEngine, err := pipeline.NewPipelineEngine(scheduler, executor, stageManager, connectorRegistry)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", constants.ErrorPipelineEngineFailed, err)
	}

	serializer := checkpoint.NewCompactJSONSerializer()
	checkpointStore, err := checkpoint.NewFileStore("./checkpoints", serializer)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", constants.ErrorCheckpointStoreFailed, err)
	}

	recovery := checkpoint.NewDefaultRecovery(checkpointStore)
	checkpointManager, err := checkpoint.NewDefaultManager(checkpointStore, serializer, recovery)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", constants.ErrorCheckpointManagerFailed, err)
	}

	return &ResumeCommand{
		configManager:     configManager,
		pipelineEngine:    pipelineEngine,
		checkpointManager: checkpointManager,
	}, nil
}

func (rc *ResumeCommand) resume(ctx context.Context, pipelineID string, flags *GlobalFlags) error {
	if rc.reset {
		return rc.resetAndRestart(ctx, pipelineID)
	}

	recoveryResult, err := rc.checkRecoverability(ctx, pipelineID)
	if err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorRecoveryCheckFailed, err)
	}

	rc.printRecoveryInfo(recoveryResult)

	if !recoveryResult.Success && !rc.force {
		return fmt.Errorf("%s: use --force to attempt recovery anyway", constants.ErrorResumeNotPossible)
	}

	checkpoint := recoveryResult.RecoveryPoint
	if checkpoint.Configuration == nil {
		return fmt.Errorf("%s", constants.ErrorCheckpointMissingConfig)
	}

	pipeline, err := rc.pipelineEngine.CreatePipeline(checkpoint.Configuration)
	if err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorPipelineRecreationFailed, err)
	}

	if err := rc.restorePipelineState(pipeline, checkpoint); err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorPipelineStateRestoreFailed, err)
	}

	if flags.Daemon {
		return rc.resumeDaemonMode(ctx, pipeline, checkpoint)
	}

	return rc.resumeForegroundMode(ctx, pipeline, checkpoint)
}

func (rc *ResumeCommand) resetAndRestart(ctx context.Context, pipelineID string) error {
	fmt.Printf(constants.MessageResettingCheckpoint+"\n", pipelineID)

	if err := rc.checkpointManager.DeleteCheckpoint(ctx, pipelineID); err != nil {
		fmt.Printf(constants.MessageWarningDeleteCheckpoint+"\n", err)
	}

	fmt.Println(constants.MessageCheckpointReset)
	return nil
}

func (rc *ResumeCommand) checkRecoverability(ctx context.Context, pipelineID string) (*checkpoint.RecoveryResult, error) {
	store := rc.checkpointManager.GetStore()
	recovery := checkpoint.NewDefaultRecovery(store)

	canRecover, err := recovery.CanRecover(ctx, pipelineID)
	if err != nil {
		return nil, fmt.Errorf("failed to check recovery status: %w", err)
	}

	if !canRecover {
		return &checkpoint.RecoveryResult{
			PipelineID: pipelineID,
			Success:    false,
			Warnings:   []string{constants.ErrorPipelineCannotRecover},
		}, nil
	}

	return recovery.RecoverPipeline(ctx, pipelineID)
}

func (rc *ResumeCommand) printRecoveryInfo(result *checkpoint.RecoveryResult) {
	fmt.Printf(constants.MessageRecoveryInfoHeader + "\n")
	fmt.Printf(constants.MessagePipelineID+"\n", result.PipelineID)
	fmt.Printf(constants.MessageRecoveryStatus)

	if result.Success {
		fmt.Printf(constants.MessageRecoverable + "\n")
	} else {
		fmt.Printf(constants.MessageNotRecoverable + "\n")
	}

	if result.RecoveryPoint != nil {
		progress := result.RecoveryPoint.Progress
		fmt.Printf(constants.MessageLastProgress+"\n",
			progress.OverallProgress, progress.ProcessedRecords)
		fmt.Printf(constants.MessageLastUpdated+"\n", result.RecoveryPoint.UpdatedAt.Format(constants.TimeFormatRFC3339))

		if len(result.StagesRecovered) > 0 {
			fmt.Printf(constants.MessageRecoverableStages+"\n", len(result.StagesRecovered))
		}
	}

	if len(result.Warnings) > 0 {
		fmt.Printf(constants.MessageWarnings + "\n")
		for _, warning := range result.Warnings {
			fmt.Printf(constants.MessageWarningPrefix+"\n", warning)
		}
	}

	fmt.Println()
}

func (rc *ResumeCommand) restorePipelineState(pipeline pipeline.Pipeline, cp *checkpoint.Checkpoint) error {
	if cp.Progress == nil {
		return fmt.Errorf("%s", constants.ErrorCheckpointMissingConfig)
	}

	stages := pipeline.GetStages()

	for stageID, stageState := range cp.StageStates {
		stage, exists := stages[stageID]
		if !exists {
			fmt.Printf(constants.MessageWarningStageNotFound+"\n", stageID)
			continue
		}

		if err := rc.restoreStageState(stage, stageState); err != nil {
			return fmt.Errorf("%s %s: %w", constants.ErrorStageRestoreFailed, stageID, err)
		}
	}

	return nil
}

func (rc *ResumeCommand) restoreStageState(stage stage.Stage, stageState *checkpoint.StageState) error {
	// This would involve:
	// 1. Setting stage status
	// 2. Restoring partition states
	// 3. Setting offsets/positions
	// 4. Updating progress counters

	if flags := GetGlobalFlags(); flags.Verbose {
		fmt.Printf(constants.MessageRestoringState+"\n",
			stageState.StageID, stageState.ProcessedRecords)
	}

	// Implement actual stage state restoration
	// This requires access to the stage instance to update its internal state
	// For now, we'll implement a basic restoration framework

	// 1. Restore stage status
	if err := rc.restoreStageStatus(stage, stageState); err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorStageStatusRestoreFailed, err)
	}

	// 2. Restore partition states
	if err := rc.restorePartitionStates(stage, stageState); err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorPartitionStatesRestoreFailed, err)
	}

	// 3. Restore offsets and positions
	if err := rc.restoreOffsets(stage, stageState); err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorOffsetsRestoreFailed, err)
	}

	// 4. Restore progress counters
	if err := rc.restoreProgressCounters(stage, stageState); err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorProgressRestoreFailed, err)
	}

	return nil
}

// restoreStageStatus restores the stage status from checkpoint
//
// Params:
// - stage: the stage instance to restore
// - stageState: the stage state from checkpoint
//
// Return:
// - error: any error that occurred during restoration
func (rc *ResumeCommand) restoreStageStatus(stg stage.Stage, stageState *checkpoint.StageState) error {
	// Convert checkpoint status to stage status
	var stageStatus string
	switch stageState.Status {
	case constants.StageStatusInitialized:
		stageStatus = constants.StageStatusInitialized
	case constants.StageStatusStarting:
		stageStatus = constants.StageStatusStarting
	case constants.StageStatusRunning:
		stageStatus = constants.StageStatusRunning
	case constants.StageStatusStopping:
		stageStatus = constants.StageStatusStopping
	case constants.StageStatusStopped:
		stageStatus = constants.StageStatusStopped
	case constants.StageStatusFailed:
		stageStatus = constants.StageStatusFailed
	case constants.StageStatusCompleted:
		stageStatus = constants.StageStatusCompleted
	default:
		stageStatus = constants.StageStatusInitialized
	}

	// Set the stage status
	stageStatusType := types.NewStageStatus(stageStatus)
	if err := stg.SetStatus(stageStatusType); err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorStageStatusRestoreFailed, err)
	}

	if flags := GetGlobalFlags(); flags.Verbose {
		fmt.Printf(constants.MessageRestoringStageStatus+"\n", stageState.StageID, stageState.Status)
	}

	return nil
}

// restorePartitionStates restores partition states from checkpoint
//
// Params:
// - stage: the stage instance to restore
// - stageState: the stage state from checkpoint
//
// Return:
// - error: any error that occurred during restoration
func (rc *ResumeCommand) restorePartitionStates(stage stage.Stage, stageState *checkpoint.StageState) error {
	// Check if there are completed or failed partitions to restore
	completedCount := len(stageState.CompletedPartitions)
	failedCount := len(stageState.FailedPartitions)

	if completedCount == 0 && failedCount == 0 {
		return nil // No partition states to restore
	}

	if flags := GetGlobalFlags(); flags.Verbose {
		fmt.Printf(constants.MessageRestoringPartitionStates+"\n",
			stageState.StageID, completedCount, failedCount)
	}

	// Restore completed partitions
	for _, partitionID := range stageState.CompletedPartitions {
		if err := rc.restorePartitionState(stage, partitionID, constants.PartitionStatusCompleted); err != nil {
			return fmt.Errorf("%s %s: %w", constants.ErrorPartitionRestoreFailed, partitionID, err)
		}
	}

	// Restore failed partitions
	for _, partitionID := range stageState.FailedPartitions {
		if err := rc.restorePartitionState(stage, partitionID, constants.PartitionStatusFailed); err != nil {
			return fmt.Errorf("%s %s: %w", constants.ErrorPartitionRestoreFailed, partitionID, err)
		}
	}

	return nil
}

// restorePartitionState restores a single partition state
//
// Params:
// - stage: the stage instance to restore
// - partitionID: the partition ID
// - status: the partition status
//
// Return:
// - error: any error that occurred during restoration
func (rc *ResumeCommand) restorePartitionState(stage stage.Stage, partitionID, status string) error {
	if flags := GetGlobalFlags(); flags.Verbose {
		fmt.Printf(constants.MessageRestoringPartition+"\n", partitionID, status)
	}

	// Implement actual partition state restoration
	// Convert status string to partition status
	var partitionStatus types.PartitionStatus
	switch status {
	case constants.PartitionStatusCompleted:
		partitionStatus = types.PartitionStatusCompleted
	case constants.PartitionStatusFailed:
		partitionStatus = types.PartitionStatusFailed
	case constants.PartitionStatusRunning:
		partitionStatus = types.PartitionStatusRunning
	case constants.PartitionStatusPending:
		partitionStatus = types.PartitionStatusPending
	case constants.PartitionStatusSkipped:
		partitionStatus = types.PartitionStatusSkipped
	case constants.PartitionStatusRetrying:
		partitionStatus = types.PartitionStatusRetrying
	default:
		partitionStatus = types.PartitionStatusPending
	}

	// Set the partition status using the stage's partition management
	if err := stage.SetPartitionStatus(partitionID, partitionStatus); err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorPartitionStatusSetFailed, err)
	}

	return nil
}

// restoreOffsets restores offsets and positions from checkpoint
//
// Params:
// - stage: the stage instance to restore
// - stageState: the stage state from checkpoint
//
// Return:
// - error: any error that occurred during restoration
func (rc *ResumeCommand) restoreOffsets(stage stage.Stage, stageState *checkpoint.StageState) error {
	// Check if there's a last offset to restore
	if stageState.LastOffset == nil {
		return nil // No offset to restore
	}

	if flags := GetGlobalFlags(); flags.Verbose {
		fmt.Printf(constants.MessageRestoringLastOffset+"\n", stageState.StageID)
	}

	// Restore the last offset
	if err := rc.restoreOffset(stage, constants.OffsetKeyLastOffset, stageState.LastOffset); err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorOffsetRestoreFailed, err)
	}

	return nil
}

// restoreOffset restores a single offset
//
// Params:
// - stage: the stage instance to restore
// - offsetKey: the offset key
// - offsetValue: the offset value from checkpoint
//
// Return:
// - error: any error that occurred during restoration
func (rc *ResumeCommand) restoreOffset(stage stage.Stage, offsetKey string, offsetValue interface{}) error {
	if flags := GetGlobalFlags(); flags.Verbose {
		fmt.Printf(constants.MessageRestoringOffset+"\n", offsetKey, offsetValue)
	}

	// Implement actual offset restoration
	// Set the offset using the stage's offset management
	if err := stage.SetOffset(offsetKey, offsetValue); err != nil {
		return fmt.Errorf("%s %s: %w", constants.ErrorOffsetSetFailed, offsetKey, err)
	}

	return nil
}

// restoreProgressCounters restores progress counters from checkpoint
//
// Params:
// - stage: the stage instance to restore
// - stageState: the stage state from checkpoint
//
// Return:
// - error: any error that occurred during restoration
func (rc *ResumeCommand) restoreProgressCounters(stage stage.Stage, stageState *checkpoint.StageState) error {
	if flags := GetGlobalFlags(); flags.Verbose {
		fmt.Printf(constants.MessageRestoringProgressCounters+"\n",
			stageState.StageID, stageState.ProcessedRecords, stageState.FailedRecords)
	}

	// Implement actual progress counter restoration
	// Set processed records count
	if err := stage.SetProcessedRecords(stageState.ProcessedRecords); err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorProcessedRecordsSetFailed, err)
	}

	// Set failed records count
	if err := stage.SetFailedRecords(stageState.FailedRecords); err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorFailedRecordsSetFailed, err)
	}

	return nil
}

func (rc *ResumeCommand) resumeForegroundMode(ctx context.Context, pipeline pipeline.Pipeline, cp *checkpoint.Checkpoint) error {
	fmt.Printf(constants.MessageResumingMigration+"\n", cp.PipelineID)
	fmt.Printf(constants.MessageFromCheckpoint+"\n", cp.UpdatedAt.Format(constants.TimeFormatRFC3339))
	fmt.Printf(constants.MessageCurrentProgress+"\n", cp.Progress.OverallProgress)
	fmt.Println()

	startTime := time.Now()

	progressTicker := time.NewTicker(time.Duration(constants.DefaultProgressIntervalSeconds) * time.Second)
	defer progressTicker.Stop()

	go rc.displayProgress(ctx, pipeline, progressTicker.C)

	if err := rc.pipelineEngine.ExecutePipeline(ctx, pipeline); err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorResumeFailed, err)
	}

	elapsed := time.Since(startTime)
	progress := pipeline.GetProgress()

	fmt.Printf(constants.MessageMigrationCompleted + "\n")
	fmt.Printf(constants.MessageResumeDuration+"\n", elapsed.Round(time.Second))
	fmt.Printf(constants.MessageTotalRecordsProcessed+"\n", progress.ProcessedRecords)
	if progress.ThroughputRPS > 0 {
		fmt.Printf(constants.MessageAverageThroughput+"\n", progress.ThroughputRPS)
	}

	return nil
}

func (rc *ResumeCommand) resumeDaemonMode(ctx context.Context, pipeline pipeline.Pipeline, cp *checkpoint.Checkpoint) error {
	fmt.Printf(constants.MessageResumingDaemonMode+"\n", cp.PipelineID)
	fmt.Printf(constants.MessageFromCheckpoint+"\n", cp.UpdatedAt.Format(constants.TimeFormatRFC3339))
	fmt.Printf(constants.MessageUseStatusCommand+"\n", cp.PipelineID)

	if err := rc.checkpointManager.EnableAutoSave(ctx, cp.PipelineID, time.Duration(constants.DefaultCheckpointIntervalSeconds)*time.Second); err != nil {
		fmt.Printf(constants.MessageWarningAutoSave+"\n", err)
	}

	fmt.Println(constants.MessageMigrationResumedBackground)

	go func() {
		if err := rc.pipelineEngine.ExecutePipeline(ctx, pipeline); err != nil {
			fmt.Printf(constants.MessageMigrationFailed+"\n", err)
		}
	}()

	<-ctx.Done()
	return nil
}

func (rc *ResumeCommand) displayProgress(ctx context.Context, pipeline pipeline.Pipeline, ticker <-chan time.Time) {
	for {
		select {
		case <-ticker:
			progress := pipeline.GetProgress()
			if progress != nil {
				fmt.Printf(constants.MessageProgressFormat,
					progress.ProcessedRecords,
					progress.TotalRecords,
					progress.OverallProgress,
					progress.ThroughputRPS,
					progress.EstimatedETA,
				)
			}
		case <-ctx.Done():
			return
		}
	}
}
