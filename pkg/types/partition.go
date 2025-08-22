package types

import (
	"time"
)

// Partition represents a data partition for parallel processing.
type Partition struct {
	ID   string        `json:"id" yaml:"id"`
	Name string        `json:"name,omitempty" yaml:"name,omitempty"`
	Type PartitionType `json:"type" yaml:"type"`

	// Partition boundaries
	StartValue interface{} `json:"start_value,omitempty" yaml:"start_value,omitempty"`
	EndValue   interface{} `json:"end_value,omitempty" yaml:"end_value,omitempty"`

	// Partition metadata
	Column    string `json:"column,omitempty" yaml:"column,omitempty"`
	Query     string `json:"query,omitempty" yaml:"query,omitempty"`
	Condition string `json:"condition,omitempty" yaml:"condition,omitempty"`

	// Size estimates
	EstimatedRows   int64 `json:"estimated_rows,omitempty" yaml:"estimated_rows,omitempty"`
	EstimatedSizeMB int64 `json:"estimated_size_mb,omitempty" yaml:"estimated_size_mb,omitempty"`

	// Processing metadata
	Status   PartitionStatus   `json:"status" yaml:"status"`
	Progress PartitionProgress `json:"progress,omitempty" yaml:"progress,omitempty"`

	// Partition-specific properties
	Properties map[string]interface{} `json:"properties,omitempty" yaml:"properties,omitempty"`

	// Timestamps
	CreatedAt   time.Time  `json:"created_at,omitempty" yaml:"created_at,omitempty"`
	StartedAt   *time.Time `json:"started_at,omitempty" yaml:"started_at,omitempty"`
	CompletedAt *time.Time `json:"completed_at,omitempty" yaml:"completed_at,omitempty"`
}

// PartitionType represents different partitioning strategies.
type PartitionType string

const (
	PartitionTypePrimaryKey PartitionType = "primary_key_range"
	PartitionTypeTimestamp  PartitionType = "timestamp"
	PartitionTypeHash       PartitionType = "hash"
	PartitionTypeFileSize   PartitionType = "file_size"
	PartitionTypeCustom     PartitionType = "custom"
	PartitionTypeModulo     PartitionType = "modulo"
	PartitionTypeList       PartitionType = "list"     // Specific value lists
	PartitionTypeRange      PartitionType = "range"    // Generic range partitioning
	PartitionTypeOptimal    PartitionType = "optimal"  // Data distribution-based
	PartitionTypeAdaptive   PartitionType = "adaptive" // Histogram-based
	PartitionTypeSkewed     PartitionType = "skewed"   // Skew-aware partitioning
)

// PartitionStatus represents the current status of a partition.
type PartitionStatus string

const (
	PartitionStatusPending   PartitionStatus = "pending"
	PartitionStatusRunning   PartitionStatus = "running"
	PartitionStatusCompleted PartitionStatus = "completed"
	PartitionStatusFailed    PartitionStatus = "failed"
	PartitionStatusSkipped   PartitionStatus = "skipped"
	PartitionStatusRetrying  PartitionStatus = "retrying"
)

// PartitionProgress tracks the progress of processing a partition.
type PartitionProgress struct {
	ProcessedRows int64 `json:"processed_rows" yaml:"processed_rows"`
	TotalRows     int64 `json:"total_rows" yaml:"total_rows"`
	FailedRows    int64 `json:"failed_rows,omitempty" yaml:"failed_rows,omitempty"`
	SkippedRows   int64 `json:"skipped_rows,omitempty" yaml:"skipped_rows,omitempty"`

	// Performance metrics
	RowsPerSecond  float64 `json:"rows_per_second,omitempty" yaml:"rows_per_second,omitempty"`
	BytesPerSecond float64 `json:"bytes_per_second,omitempty" yaml:"bytes_per_second,omitempty"`

	// Timing
	ElapsedSeconds float64 `json:"elapsed_seconds,omitempty" yaml:"elapsed_seconds,omitempty"`
	ETASeconds     float64 `json:"eta_seconds,omitempty" yaml:"eta_seconds,omitempty"`

	// Current operation
	CurrentBatch int `json:"current_batch,omitempty" yaml:"current_batch,omitempty"`
	TotalBatches int `json:"total_batches,omitempty" yaml:"total_batches,omitempty"`

	// Memory usage
	MemoryUsageMB float64 `json:"memory_usage_mb,omitempty" yaml:"memory_usage_mb,omitempty"`

	// Last update
	LastUpdated time.Time `json:"last_updated" yaml:"last_updated"`
}

// PartitionSpec defines how to create partitions for a data source.
type PartitionSpec struct {
	Type   PartitionType `json:"type" yaml:"type"`
	Column string        `json:"column,omitempty" yaml:"column,omitempty"`
	Size   int64         `json:"size,omitempty" yaml:"size,omitempty"`       // Records per partition
	SizeMB int64         `json:"size_mb,omitempty" yaml:"size_mb,omitempty"` // MB per partition

	// Type-specific configuration
	TimeWindow  string `json:"time_window,omitempty" yaml:"time_window,omitempty"` // 1h, 1d, etc.
	HashBuckets int    `json:"hash_buckets,omitempty" yaml:"hash_buckets,omitempty"`
	CustomQuery string `json:"custom_query,omitempty" yaml:"custom_query,omitempty"`

	// Optimization hints
	MaxPartitions int `json:"max_partitions,omitempty" yaml:"max_partitions,omitempty"`
	MinPartitions int `json:"min_partitions,omitempty" yaml:"min_partitions,omitempty"`

	// Properties for specific systems
	Properties map[string]interface{} `json:"properties,omitempty" yaml:"properties,omitempty"`
}
