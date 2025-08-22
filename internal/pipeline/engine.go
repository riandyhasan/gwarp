package pipeline

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/internal/stage"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	ErrorPipelineConfigRequired    = "pipeline config is required"
	ErrorPipelineNotFound          = "pipeline not found"
	ErrorPipelineAlreadyRunning    = "pipeline already running"
	ErrorPipelineNotRunning        = "pipeline not running"
	ErrorSchedulerRequired         = "scheduler is required"
	ErrorExecutorRequired          = "executor is required"
	ErrorStageManagerRequired      = "stage manager is required"
	ErrorConnectorRegistryRequired = "connector registry is required"
)

type PipelineEngine struct {
	pipelines         map[string]Pipeline
	scheduler         Scheduler
	executor          Executor
	stageManager      stage.StageManager
	connectorRegistry connectors.Registry
	mutex             sync.RWMutex
}

type EngineStats struct {
	TotalPipelines   int `json:"total_pipelines"`
	RunningPipelines int `json:"running_pipelines"`
	PausedPipelines  int `json:"paused_pipelines"`
	FailedPipelines  int `json:"failed_pipelines"`
}

type DefaultPipeline struct {
	id           string
	name         string
	status       PipelineStatus
	metadata     *PipelineMetadata
	progress     *PipelineProgress
	stages       map[string]stage.Stage
	stageManager stage.StageManager
	config       *types.PipelineConfig
	startTime    time.Time
	mutex        sync.RWMutex
}

func NewPipelineEngine(
	scheduler Scheduler,
	executor Executor,
	stageManager stage.StageManager,
	connectorRegistry connectors.Registry,
) (*PipelineEngine, error) {
	if scheduler == nil {
		return nil, fmt.Errorf(ErrorSchedulerRequired)
	}
	if executor == nil {
		return nil, fmt.Errorf(ErrorExecutorRequired)
	}
	if stageManager == nil {
		return nil, fmt.Errorf(ErrorStageManagerRequired)
	}
	if connectorRegistry == nil {
		return nil, fmt.Errorf(ErrorConnectorRegistryRequired)
	}

	return &PipelineEngine{
		pipelines:         make(map[string]Pipeline),
		scheduler:         scheduler,
		executor:          executor,
		stageManager:      stageManager,
		connectorRegistry: connectorRegistry,
	}, nil
}

func (e *PipelineEngine) ExecutePipeline(ctx context.Context, pipeline Pipeline) error {
	if pipeline == nil {
		return fmt.Errorf("pipeline is required")
	}

	pipelineID := pipeline.GetID()
	if pipelineID == "" {
		return fmt.Errorf("pipeline ID is required")
	}

	e.mutex.Lock()
	if _, exists := e.pipelines[pipelineID]; exists {
		e.mutex.Unlock()
		return fmt.Errorf("%s: %s", ErrorPipelineAlreadyRunning, pipelineID)
	}
	e.pipelines[pipelineID] = pipeline
	e.mutex.Unlock()

	defer func() {
		e.mutex.Lock()
		delete(e.pipelines, pipelineID)
		e.mutex.Unlock()
	}()

	if err := pipeline.Start(ctx); err != nil {
		return fmt.Errorf("failed to start pipeline: %w", err)
	}

	plan, err := e.scheduler.GetExecutionPlan(pipeline)
	if err != nil {
		return fmt.Errorf("failed to create execution plan: %w", err)
	}

	if err := e.executor.Execute(ctx, plan, pipeline); err != nil {
		return fmt.Errorf("pipeline execution failed: %w", err)
	}

	return nil
}

func (e *PipelineEngine) CreatePipeline(config *types.PipelineConfig) (Pipeline, error) {
	if config == nil {
		return nil, fmt.Errorf(ErrorPipelineConfigRequired)
	}

	if err := e.ValidatePipeline(config); err != nil {
		return nil, fmt.Errorf("pipeline validation failed: %w", err)
	}

	pipeline := NewDefaultPipeline(e.stageManager)

	if err := pipeline.Initialize(context.Background(), config); err != nil {
		return nil, fmt.Errorf("pipeline initialization failed: %w", err)
	}

	return pipeline, nil
}

func (e *PipelineEngine) ValidatePipeline(config *types.PipelineConfig) error {
	if config == nil {
		return fmt.Errorf(ErrorPipelineConfigRequired)
	}

	if config.Pipeline.ID == "" {
		return fmt.Errorf("pipeline ID is required")
	}

	if config.Pipeline.Name == "" {
		return fmt.Errorf("pipeline name is required")
	}

	if len(config.Pipeline.Stages) == 0 {
		return fmt.Errorf("pipeline must have at least one stage")
	}

	if err := e.scheduler.ValidateDAG(config.Pipeline.Stages); err != nil {
		return fmt.Errorf("DAG validation failed: %w", err)
	}

	for _, stageConfig := range config.Pipeline.Stages {
		if err := e.validateStageConfig(stageConfig); err != nil {
			return fmt.Errorf("stage %s validation failed: %w", stageConfig.ID, err)
		}
	}

	return nil
}

func (e *PipelineEngine) GetRunningPipelines() map[string]Pipeline {
	e.mutex.RLock()
	defer e.mutex.RUnlock()

	pipelines := make(map[string]Pipeline)
	for id, pipeline := range e.pipelines {
		if pipeline.IsRunning() {
			pipelines[id] = pipeline
		}
	}

	return pipelines
}

func (e *PipelineEngine) GetPipeline(pipelineID string) (Pipeline, bool) {
	e.mutex.RLock()
	defer e.mutex.RUnlock()

	pipeline, exists := e.pipelines[pipelineID]
	return pipeline, exists
}

func (e *PipelineEngine) StopPipeline(ctx context.Context, pipelineID string) error {
	pipeline, exists := e.GetPipeline(pipelineID)
	if !exists {
		return fmt.Errorf("%s: %s", ErrorPipelineNotFound, pipelineID)
	}

	return pipeline.Stop(ctx)
}

func (e *PipelineEngine) PausePipeline(ctx context.Context, pipelineID string) error {
	pipeline, exists := e.GetPipeline(pipelineID)
	if !exists {
		return fmt.Errorf("%s: %s", ErrorPipelineNotFound, pipelineID)
	}

	return pipeline.Pause(ctx)
}

func (e *PipelineEngine) ResumePipeline(ctx context.Context, pipelineID string) error {
	pipeline, exists := e.GetPipeline(pipelineID)
	if !exists {
		return fmt.Errorf("%s: %s", ErrorPipelineNotFound, pipelineID)
	}

	return pipeline.Resume(ctx)
}

func (e *PipelineEngine) validateStageConfig(stageConfig types.StageConfig) error {
	if stageConfig.ID == "" {
		return fmt.Errorf("stage ID is required")
	}

	if stageConfig.Type == "" {
		return fmt.Errorf("stage type is required")
	}

	if stageConfig.Config == nil {
		return fmt.Errorf("stage config is required")
	}

	if err := e.connectorRegistry.ValidateConnectorConfig(stageConfig.Type, stageConfig.Config); err != nil {
		return fmt.Errorf("connector config validation failed: %w", err)
	}

	return nil
}

func (e *PipelineEngine) GetEngineStats() *EngineStats {
	e.mutex.RLock()
	defer e.mutex.RUnlock()

	stats := &EngineStats{
		TotalPipelines:   len(e.pipelines),
		RunningPipelines: 0,
		PausedPipelines:  0,
		FailedPipelines:  0,
	}

	for _, pipeline := range e.pipelines {
		switch pipeline.GetStatus() {
		case PipelineStatusRunning:
			stats.RunningPipelines++
		case PipelineStatusPaused:
			stats.PausedPipelines++
		case PipelineStatusFailed:
			stats.FailedPipelines++
		}
	}

	return stats
}

func (e *PipelineEngine) Shutdown(ctx context.Context) error {
	e.mutex.Lock()
	defer e.mutex.Unlock()

	var errors []error
	for id, pipeline := range e.pipelines {
		if pipeline.IsRunning() {
			if err := pipeline.Stop(ctx); err != nil {
				errors = append(errors, fmt.Errorf("failed to stop pipeline %s: %w", id, err))
			}
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("failed to shutdown %d pipelines", len(errors))
	}

	return nil
}

func NewDefaultPipeline(stageManager stage.StageManager) *DefaultPipeline {
	return &DefaultPipeline{
		status:       PipelineStatusInitialized,
		metadata:     &PipelineMetadata{},
		progress:     &PipelineProgress{},
		stages:       make(map[string]stage.Stage),
		stageManager: stageManager,
	}
}

func (p *DefaultPipeline) Initialize(ctx context.Context, config *types.PipelineConfig) error {
	if config == nil {
		return fmt.Errorf(ErrorPipelineConfigRequired)
	}

	p.mutex.Lock()
	defer p.mutex.Unlock()

	p.config = config
	p.id = config.Pipeline.ID
	p.name = config.Pipeline.Name

	p.metadata = &PipelineMetadata{
		ID:          config.Pipeline.ID,
		Name:        config.Pipeline.Name,
		Description: config.Pipeline.Description,
		Version:     config.Pipeline.Version,
		CreatedAt:   time.Now().Format(constants.TimeFormatRFC3339),
		Tags:        config.Pipeline.Tags,
		Properties:  make(map[string]string),
	}

	p.progress = &PipelineProgress{
		TotalStages:      len(config.Pipeline.Stages),
		CompletedStages:  0,
		RunningStages:    0,
		FailedStages:     0,
		TotalRecords:     0,
		ProcessedRecords: 0,
		FailedRecords:    0,
		ThroughputRPS:    0.0,
		OverallProgress:  0.0,
	}

	stageConfigs := make([]*types.StageConfig, len(config.Pipeline.Stages))
	for i := range config.Pipeline.Stages {
		stageConfigs[i] = &config.Pipeline.Stages[i]
	}

	if err := p.stageManager.InitializeStages(ctx, stageConfigs); err != nil {
		return fmt.Errorf("failed to initialize stages: %w", err)
	}

	for _, stageConfig := range config.Pipeline.Stages {
		if stage, exists := p.stageManager.GetStage(stageConfig.ID); exists {
			p.stages[stageConfig.ID] = stage
		}
	}

	p.status = PipelineStatusInitialized
	return nil
}

func (p *DefaultPipeline) Start(ctx context.Context) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if p.status != PipelineStatusInitialized && p.status != PipelineStatusStopped {
		return fmt.Errorf("invalid pipeline status for start: %s", p.status)
	}

	p.status = PipelineStatusStarting
	p.startTime = time.Now()
	p.metadata.StartedAt = p.startTime.Format(constants.TimeFormatRFC3339)

	var stageIDs []string
	for stageID := range p.stages {
		stageIDs = append(stageIDs, stageID)
	}

	if err := p.stageManager.StartStages(ctx, stageIDs); err != nil {
		p.status = PipelineStatusFailed
		return fmt.Errorf("failed to start stages: %w", err)
	}

	p.status = PipelineStatusRunning
	return nil
}

func (p *DefaultPipeline) Stop(ctx context.Context) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if p.status != PipelineStatusRunning && p.status != PipelineStatusPaused {
		return fmt.Errorf("invalid pipeline status for stop: %s", p.status)
	}

	p.status = PipelineStatusStopping

	var stageIDs []string
	for stageID := range p.stages {
		stageIDs = append(stageIDs, stageID)
	}

	if err := p.stageManager.StopStages(ctx, stageIDs); err != nil {
		p.status = PipelineStatusFailed
		return fmt.Errorf("failed to stop stages: %w", err)
	}

	p.status = PipelineStatusStopped
	p.metadata.CompletedAt = time.Now().Format(constants.TimeFormatRFC3339)
	return nil
}

func (p *DefaultPipeline) Pause(ctx context.Context) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if p.status != PipelineStatusRunning {
		return fmt.Errorf("invalid pipeline status for pause: %s", p.status)
	}

	p.status = PipelineStatusPaused
	return nil
}

func (p *DefaultPipeline) Resume(ctx context.Context) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if p.status != PipelineStatusPaused {
		return fmt.Errorf("invalid pipeline status for resume: %s", p.status)
	}

	p.status = PipelineStatusRunning
	return nil
}

func (p *DefaultPipeline) GetID() string {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.id
}

func (p *DefaultPipeline) GetStatus() PipelineStatus {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.status
}

func (p *DefaultPipeline) GetProgress() *PipelineProgress {
	p.mutex.RLock()
	defer p.mutex.RUnlock()

	p.updateProgress()
	return p.progress
}

func (p *DefaultPipeline) GetMetadata() *PipelineMetadata {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.metadata
}

func (p *DefaultPipeline) GetStages() map[string]stage.Stage {
	p.mutex.RLock()
	defer p.mutex.RUnlock()

	stages := make(map[string]stage.Stage)
	for id, stg := range p.stages {
		stages[id] = stg
	}
	return stages
}

func (p *DefaultPipeline) GetStage(stageID string) (stage.Stage, bool) {
	p.mutex.RLock()
	defer p.mutex.RUnlock()

	stg, exists := p.stages[stageID]
	return stg, exists
}

func (p *DefaultPipeline) IsRunning() bool {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.status == PipelineStatusRunning
}

func (p *DefaultPipeline) IsPaused() bool {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.status == PipelineStatusPaused
}

func (p *DefaultPipeline) IsCompleted() bool {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.status == PipelineStatusCompleted
}

func (p *DefaultPipeline) IsFailed() bool {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.status == PipelineStatusFailed
}

func (p *DefaultPipeline) updateProgress() {
	if len(p.stages) == 0 {
		return
	}

	var totalRecords, processedRecords, failedRecords int64
	var runningStages, completedStages, failedStages int

	for _, stg := range p.stages {
		progress := stg.GetProgress()
		if progress != nil {
			totalRecords += progress.ProcessedRecords + progress.FailedRecords
			processedRecords += progress.ProcessedRecords
			failedRecords += progress.FailedRecords
		}

		switch stg.GetStatus() {
		case types.StageStatusRunning:
			runningStages++
		case types.StageStatusCompleted:
			completedStages++
		case types.StageStatusFailed:
			failedStages++
		}
	}

	p.progress.TotalRecords = totalRecords
	p.progress.ProcessedRecords = processedRecords
	p.progress.FailedRecords = failedRecords
	p.progress.RunningStages = runningStages
	p.progress.CompletedStages = completedStages
	p.progress.FailedStages = failedStages

	if p.progress.TotalStages > 0 {
		p.progress.OverallProgress = float64(completedStages) / float64(p.progress.TotalStages) * 100
	}

	if !p.startTime.IsZero() {
		elapsed := time.Since(p.startTime).Seconds()
		p.progress.ElapsedTimeS = int64(elapsed)

		if elapsed > 0 && processedRecords > 0 {
			p.progress.ThroughputRPS = float64(processedRecords) / elapsed
		}
	}
}
