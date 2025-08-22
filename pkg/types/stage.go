package types

import "time"

// StageMetadata represents metadata about a stage
// Moved from internal/stage/interfaces.go for shared use
type StageMetadata struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Type        string            `json:"type"`
	Description string            `json:"description"`
	Version     string            `json:"version"`
	Tags        []string          `json:"tags"`
	Properties  map[string]string `json:"properties"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
}

// StageProgress represents the progress of a stage
// Moved from internal/stage/interfaces.go for shared use
type StageProgress struct {
	ProcessedBatches  int64   `json:"processed_batches"`
	ProcessedRecords  int64   `json:"processed_records"`
	FailedBatches     int64   `json:"failed_batches"`
	FailedRecords     int64   `json:"failed_records"`
	ThroughputRPS     float64 `json:"throughput_rps"`
	MemoryUsageMB     float64 `json:"memory_usage_mb"`
	LastProcessedAt   string  `json:"last_processed_at"`
	StartTime         string  `json:"start_time"`
	EstimatedTimeLeft string  `json:"estimated_time_left,omitempty"`
}

type StageStatus string

const (
	StageStatusInitialized StageStatus = "initialized"
	StageStatusStarting    StageStatus = "starting"
	StageStatusRunning     StageStatus = "running"
	StageStatusStopping    StageStatus = "stopping"
	StageStatusStopped     StageStatus = "stopped"
	StageStatusFailed      StageStatus = "failed"
	StageStatusCompleted   StageStatus = "completed"
)

// NewStageStatus creates a StageStatus from a string value
func NewStageStatus(status string) StageStatus {
	return StageStatus(status)
}
