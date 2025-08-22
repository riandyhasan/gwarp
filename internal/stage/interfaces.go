package stage

import (
	"context"

	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/pkg/types"
)

//go:generate mockery --name=Stage --output=./mocks
type Stage interface {
	Initialize(ctx context.Context, config *types.StageConfig) error
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Process(ctx context.Context, batch *types.Batch) ([]*types.Batch, error)

	GetID() string
	GetType() string
	GetStatus() types.StageStatus
	GetMetadata() *types.StageMetadata
	GetInputChannels() []string
	GetOutputChannels() []string
	GetConfig() *types.StageConfig

	IsRunning() bool
	IsInitialized() bool
	IsStopped() bool

	HandleError(ctx context.Context, err error, batch *types.Batch) error
	GetProgress() *types.StageProgress

	// State restoration methods for checkpoint recovery
	SetStatus(status types.StageStatus) error
	SetProgress(progress *types.StageProgress) error
	SetProcessedRecords(count int64) error
	SetFailedRecords(count int64) error
	SetOffset(offsetKey string, offsetValue interface{}) error
	SetPartitionStatus(partitionID string, status types.PartitionStatus) error
}

//go:generate mockery --name=SourceStage --output=./mocks
type SourceStage interface {
	Stage
	Read(ctx context.Context, partition *types.Partition) (*types.Batch, error)
	GetPartitions(ctx context.Context) ([]*types.Partition, error)
	EstimateWork(ctx context.Context) (*WorkEstimate, error)
}

//go:generate mockery --name=SinkStage --output=./mocks
type SinkStage interface {
	Stage
	Write(ctx context.Context, batch *types.Batch) error
	Flush(ctx context.Context) error
	PrepareTarget(ctx context.Context, schema *types.Schema) error
}

//go:generate mockery --name=TransformStage --output=./mocks
type TransformStage interface {
	Stage
	Transform(ctx context.Context, batch *types.Batch) (*types.Batch, error)
	GetTransformSchema(inputSchema *types.Schema) (*types.Schema, error)
}

//go:generate mockery --name=StageFactory --output=./mocks
type StageFactory interface {
	CreateStage(config *types.StageConfig, connectorRegistry connectors.Registry) (Stage, error)
	GetSupportedTypes() []string
	ValidateStageConfig(config *types.StageConfig) error
}

//go:generate mockery --name=StageManager --output=./mocks
type StageManager interface {
	CreateStage(config *types.StageConfig) (Stage, error)
	GetStage(stageID string) (Stage, bool)
	RegisterStage(stage Stage) error
	UnregisterStage(stageID string) error
	GetAllStages() map[string]Stage
	GetStagesByType(stageType string) []Stage
	InitializeStages(ctx context.Context, configs []*types.StageConfig) error
	StartStages(ctx context.Context, stageIDs []string) error
	StopStages(ctx context.Context, stageIDs []string) error
	GetStagesStatus() map[string]types.StageStatus

	// Partition management for checkpoint restoration
	GetPartition(stageID, partitionID string) (*types.Partition, bool)
	SetPartitionStatus(stageID, partitionID string, status types.PartitionStatus) error
	GetPartitionsByStatus(stageID string, status types.PartitionStatus) ([]*types.Partition, error)
}

type WorkEstimate struct {
	TotalPartitions int64 `json:"total_partitions"`
	TotalRecords    int64 `json:"total_records"`
	EstimatedSizeMB int64 `json:"estimated_size_mb"`
	EstimatedTimeS  int64 `json:"estimated_time_s"`
}
