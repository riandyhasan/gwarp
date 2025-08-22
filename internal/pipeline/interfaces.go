package pipeline

import (
	"context"

	"github.com/riandyhasan/gwarp/internal/stage"
	"github.com/riandyhasan/gwarp/pkg/types"
)

//go:generate mockery --name=Pipeline --output=./mocks
type Pipeline interface {
	Initialize(ctx context.Context, config *types.PipelineConfig) error
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Pause(ctx context.Context) error
	Resume(ctx context.Context) error

	GetID() string
	GetStatus() PipelineStatus
	GetProgress() *PipelineProgress
	GetMetadata() *PipelineMetadata

	GetStages() map[string]stage.Stage
	GetStage(stageID string) (stage.Stage, bool)

	IsRunning() bool
	IsPaused() bool
	IsCompleted() bool
	IsFailed() bool
}

//go:generate mockery --name=Engine --output=./mocks
type Engine interface {
	ExecutePipeline(ctx context.Context, pipeline Pipeline) error
	CreatePipeline(config *types.PipelineConfig) (Pipeline, error)
	ValidatePipeline(config *types.PipelineConfig) error

	GetRunningPipelines() map[string]Pipeline
	GetPipeline(pipelineID string) (Pipeline, bool)
	StopPipeline(ctx context.Context, pipelineID string) error
	PausePipeline(ctx context.Context, pipelineID string) error
	ResumePipeline(ctx context.Context, pipelineID string) error
}

//go:generate mockery --name=Scheduler --output=./mocks
type Scheduler interface {
	Schedule(ctx context.Context, pipeline Pipeline) error
	GetExecutionPlan(pipeline Pipeline) (*ExecutionPlan, error)
	ValidateDAG(stages []types.StageConfig) error
	GetTopologicalOrder(stages []types.StageConfig) ([]string, error)
}

//go:generate mockery --name=Executor --output=./mocks
type Executor interface {
	Execute(ctx context.Context, plan *ExecutionPlan, pipeline Pipeline) error
	ExecuteStage(ctx context.Context, stageID string, pipeline Pipeline) error
	GetWorkerPool() WorkerPool
	SetBatchSize(size int)
	SetWorkerCount(count int)
}

//go:generate mockery --name=WorkerPool --output=./mocks
type WorkerPool interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Submit(task Task) error
	GetStats() *WorkerStats
	Resize(newSize int) error
}

//go:generate mockery --name=Task --output=./mocks
type Task interface {
	Execute(ctx context.Context) error
	GetID() string
	GetType() TaskType
	GetPriority() int
}

type PipelineStatus string

const (
	PipelineStatusInitialized PipelineStatus = "initialized"
	PipelineStatusStarting    PipelineStatus = "starting"
	PipelineStatusRunning     PipelineStatus = "running"
	PipelineStatusPaused      PipelineStatus = "paused"
	PipelineStatusStopping    PipelineStatus = "stopping"
	PipelineStatusStopped     PipelineStatus = "stopped"
	PipelineStatusCompleted   PipelineStatus = "completed"
	PipelineStatusFailed      PipelineStatus = "failed"
)

type TaskType string

const (
	TaskTypeStageExecution  TaskType = "stage_execution"
	TaskTypeBatchProcessing TaskType = "batch_processing"
	TaskTypeDataTransfer    TaskType = "data_transfer"
)

type PipelineProgress struct {
	TotalStages      int     `json:"total_stages"`
	CompletedStages  int     `json:"completed_stages"`
	RunningStages    int     `json:"running_stages"`
	FailedStages     int     `json:"failed_stages"`
	TotalRecords     int64   `json:"total_records"`
	ProcessedRecords int64   `json:"processed_records"`
	FailedRecords    int64   `json:"failed_records"`
	ThroughputRPS    float64 `json:"throughput_rps"`
	OverallProgress  float64 `json:"overall_progress"`
	EstimatedETA     string  `json:"estimated_eta"`
	ElapsedTimeS     int64   `json:"elapsed_time_s"`
}

type PipelineMetadata struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Description string            `json:"description"`
	Version     string            `json:"version"`
	CreatedAt   string            `json:"created_at"`
	StartedAt   string            `json:"started_at"`
	CompletedAt string            `json:"completed_at"`
	Tags        []string          `json:"tags"`
	Properties  map[string]string `json:"properties"`
}

type ExecutionPlan struct {
	PipelineID        string              `json:"pipeline_id"`
	Stages            []StageExecution    `json:"stages"`
	Dependencies      map[string][]string `json:"dependencies"`
	TopologicalOrder  []string            `json:"topological_order"`
	ParallelGroups    [][]string          `json:"parallel_groups"`
	EstimatedDuration int64               `json:"estimated_duration_s"`
}

type StageExecution struct {
	StageID           string   `json:"stage_id"`
	Dependencies      []string `json:"dependencies"`
	CanRunInParallel  bool     `json:"can_run_in_parallel"`
	Priority          int      `json:"priority"`
	EstimatedDuration int64    `json:"estimated_duration_s"`
}

type WorkerStats struct {
	TotalWorkers   int   `json:"total_workers"`
	ActiveWorkers  int   `json:"active_workers"`
	IdleWorkers    int   `json:"idle_workers"`
	QueuedTasks    int   `json:"queued_tasks"`
	CompletedTasks int64 `json:"completed_tasks"`
	FailedTasks    int64 `json:"failed_tasks"`
}
