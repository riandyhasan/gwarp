package checkpoint

import (
	"context"
	"time"

	"github.com/riandyhasan/gwarp/pkg/types"
)

//go:generate mockery --name=Manager --output=./mocks
type Manager interface {
	SaveCheckpoint(ctx context.Context, checkpoint *Checkpoint) error
	LoadCheckpoint(ctx context.Context, pipelineID string) (*Checkpoint, error)
	DeleteCheckpoint(ctx context.Context, pipelineID string) error
	ListCheckpoints(ctx context.Context) ([]*CheckpointMetadata, error)

	CreateCheckpoint(pipelineID string, progress *PipelineProgress) *Checkpoint
	UpdateCheckpoint(checkpoint *Checkpoint, progress *PipelineProgress) error
	GetLatestCheckpoint(ctx context.Context, pipelineID string) (*Checkpoint, error)

	EnableAutoSave(ctx context.Context, pipelineID string, interval time.Duration) error
	DisableAutoSave(ctx context.Context, pipelineID string) error

	CleanupOldCheckpoints(ctx context.Context, maxAge time.Duration) error

	GetStore() Store
}

//go:generate mockery --name=Store --output=./mocks
type Store interface {
	Save(ctx context.Context, checkpoint *Checkpoint) error
	Load(ctx context.Context, pipelineID string) (*Checkpoint, error)
	Delete(ctx context.Context, pipelineID string) error
	List(ctx context.Context) ([]*CheckpointMetadata, error)
	Exists(ctx context.Context, pipelineID string) (bool, error)

	GetStorageType() StorageType
	GetStorageSize(ctx context.Context) (int64, error)
	Cleanup(ctx context.Context, maxAge time.Duration) error
}

//go:generate mockery --name=Serializer --output=./mocks
type Serializer interface {
	Serialize(checkpoint *Checkpoint) ([]byte, error)
	Deserialize(data []byte) (*Checkpoint, error)
	GetFormat() SerializationFormat
}

//go:generate mockery --name=Recovery --output=./mocks
type Recovery interface {
	CanRecover(ctx context.Context, pipelineID string) (bool, error)
	RecoverPipeline(ctx context.Context, pipelineID string) (*RecoveryResult, error)
	ValidateCheckpoint(checkpoint *Checkpoint) error
	RepairCheckpoint(checkpoint *Checkpoint) (*Checkpoint, error)
}

type StorageType string

const (
	StorageTypeFile     StorageType = "file"
	StorageTypeMemory   StorageType = "memory"
	StorageTypeDatabase StorageType = "database"
	StorageTypeS3       StorageType = "s3"
)

type SerializationFormat string

const (
	SerializationFormatJSON   SerializationFormat = "json"
	SerializationFormatBinary SerializationFormat = "binary"
	SerializationFormatGob    SerializationFormat = "gob"
)

type CheckpointStatus string

const (
	CheckpointStatusActive    CheckpointStatus = "active"
	CheckpointStatusCompleted CheckpointStatus = "completed"
	CheckpointStatusFailed    CheckpointStatus = "failed"
	CheckpointStatusCorrupted CheckpointStatus = "corrupted"
)

type Checkpoint struct {
	PipelineID string           `json:"pipeline_id"`
	Version    string           `json:"version"`
	Status     CheckpointStatus `json:"status"`
	CreatedAt  time.Time        `json:"created_at"`
	UpdatedAt  time.Time        `json:"updated_at"`

	Progress      *PipelineProgress      `json:"progress"`
	StageStates   map[string]*StageState `json:"stage_states"`
	Configuration *types.PipelineConfig  `json:"configuration"`

	Metadata map[string]string `json:"metadata"`
	Checksum string            `json:"checksum"`
}

type PipelineProgress struct {
	TotalStages      int       `json:"total_stages"`
	CompletedStages  int       `json:"completed_stages"`
	RunningStages    int       `json:"running_stages"`
	FailedStages     int       `json:"failed_stages"`
	TotalRecords     int64     `json:"total_records"`
	ProcessedRecords int64     `json:"processed_records"`
	FailedRecords    int64     `json:"failed_records"`
	ThroughputRPS    float64   `json:"throughput_rps"`
	OverallProgress  float64   `json:"overall_progress"`
	EstimatedETA     string    `json:"estimated_eta"`
	ElapsedTimeS     int64     `json:"elapsed_time_s"`
	StartedAt        time.Time `json:"started_at"`
	LastUpdatedAt    time.Time `json:"last_updated_at"`
}

type StageState struct {
	StageID             string                 `json:"stage_id"`
	Status              string                 `json:"status"`
	ProcessedRecords    int64                  `json:"processed_records"`
	FailedRecords       int64                  `json:"failed_records"`
	CurrentPartition    *types.Partition       `json:"current_partition"`
	CompletedPartitions []string               `json:"completed_partitions"`
	FailedPartitions    []string               `json:"failed_partitions"`
	LastOffset          interface{}            `json:"last_offset"`
	ErrorCount          int                    `json:"error_count"`
	LastError           *CheckpointError       `json:"last_error"`
	Metadata            map[string]interface{} `json:"metadata"`
	UpdatedAt           time.Time              `json:"updated_at"`
}

type CheckpointError struct {
	Message   string                 `json:"message"`
	Type      string                 `json:"type"`
	Stage     string                 `json:"stage"`
	Partition string                 `json:"partition,omitempty"`
	Timestamp time.Time              `json:"timestamp"`
	Context   map[string]interface{} `json:"context,omitempty"`
}

type CheckpointMetadata struct {
	PipelineID string           `json:"pipeline_id"`
	Status     CheckpointStatus `json:"status"`
	CreatedAt  time.Time        `json:"created_at"`
	UpdatedAt  time.Time        `json:"updated_at"`
	Size       int64            `json:"size"`
	Progress   float64          `json:"progress"`
	Version    string           `json:"version"`
}

type RecoveryResult struct {
	PipelineID       string      `json:"pipeline_id"`
	RecoveredAt      time.Time   `json:"recovered_at"`
	RecoveryPoint    *Checkpoint `json:"recovery_point"`
	StagesRecovered  []string    `json:"stages_recovered"`
	RecordsRecovered int64       `json:"records_recovered"`
	Warnings         []string    `json:"warnings"`
	Success          bool        `json:"success"`
}
