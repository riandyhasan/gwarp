package types

import (
	"time"
)

// PipelineConfig represents the complete pipeline configuration.
type PipelineConfig struct {
	Pipeline Pipeline `yaml:"pipeline" json:"pipeline"`
}

// Pipeline represents the main pipeline configuration.
type Pipeline struct {
	ID          string `yaml:"id" json:"id"`
	Name        string `yaml:"name" json:"name"`
	Description string `yaml:"description,omitempty" json:"description,omitempty"`
	Version     string `yaml:"version,omitempty" json:"version,omitempty"`

	// Global settings
	Batch         BatchConfig         `yaml:"batch" json:"batch"`
	Parallelism   ParallelismConfig   `yaml:"parallelism" json:"parallelism"`
	ErrorHandling ErrorHandlingConfig `yaml:"error_handling" json:"error_handling"`
	Progress      ProgressConfig      `yaml:"progress" json:"progress"`
	Checkpoint    CheckpointConfig    `yaml:"checkpoint" json:"checkpoint"`
	Monitoring    MonitoringConfig    `yaml:"monitoring" json:"monitoring"`

	// Pipeline stages
	Stages []StageConfig `yaml:"stages" json:"stages"`

	// Metadata
	CreatedAt time.Time `yaml:"created_at,omitempty" json:"created_at,omitempty"`
	UpdatedAt time.Time `yaml:"updated_at,omitempty" json:"updated_at,omitempty"`
	Tags      []string  `yaml:"tags,omitempty" json:"tags,omitempty"`
}

// StageConfig represents a single stage in the pipeline.
type StageConfig struct {
	ID          string `yaml:"id" json:"id"`
	Name        string `yaml:"name,omitempty" json:"name,omitempty"`
	Type        string `yaml:"type" json:"type"` // postgres, bigquery, csv, kafka, api
	Description string `yaml:"description,omitempty" json:"description,omitempty"`

	// Stage connections
	Inputs  []string `yaml:"inputs,omitempty" json:"inputs,omitempty"`
	Outputs []string `yaml:"outputs,omitempty" json:"outputs,omitempty"`

	// Stage-specific configuration
	Config map[string]interface{} `yaml:"config" json:"config"`

	// Override global settings for this stage
	Batch         *BatchConfig         `yaml:"batch,omitempty" json:"batch,omitempty"`
	Parallelism   *ParallelismConfig   `yaml:"parallelism,omitempty" json:"parallelism,omitempty"`
	ErrorHandling *ErrorHandlingConfig `yaml:"error_handling,omitempty" json:"error_handling,omitempty"`

	// Partitioning settings
	Partitioning *PartitioningConfig `yaml:"partitioning,omitempty" json:"partitioning,omitempty"`

	// Conditional execution
	Condition *ConditionConfig `yaml:"condition,omitempty" json:"condition,omitempty"`
}

// BatchConfig controls batch processing parameters.
type BatchConfig struct {
	Size     int `yaml:"size" json:"size"`           // Records per batch
	SizeMB   int `yaml:"size_mb" json:"size_mb"`     // Memory limit per batch (MB)
	TimeoutS int `yaml:"timeout_s" json:"timeout_s"` // Batch timeout (seconds)
}

// ParallelismConfig controls concurrency settings.
type ParallelismConfig struct {
	Workers     int `yaml:"workers" json:"workers"`                           // Number of worker goroutines
	MaxMemoryMB int `yaml:"max_memory_mb" json:"max_memory_mb"`               // Maximum memory usage (MB)
	QueueSize   int `yaml:"queue_size,omitempty" json:"queue_size,omitempty"` // Channel buffer size
}

// ErrorHandlingConfig controls error handling behavior.
type ErrorHandlingConfig struct {
	MaxRetries            int                    `yaml:"max_retries" json:"max_retries"`
	RetryBackoffMS        int                    `yaml:"retry_backoff_ms" json:"retry_backoff_ms"`
	ErrorThresholdPercent float64                `yaml:"error_threshold_percent" json:"error_threshold_percent"`
	SkipInvalidRecords    bool                   `yaml:"skip_invalid_records" json:"skip_invalid_records"`
	StopOnError           bool                   `yaml:"stop_on_error,omitempty" json:"stop_on_error,omitempty"`
	DeadLetterQueue       *DeadLetterQueueConfig `yaml:"dead_letter_queue,omitempty" json:"dead_letter_queue,omitempty"`
}

// DeadLetterQueueConfig configures failed record handling.
type DeadLetterQueueConfig struct {
	Enabled bool   `yaml:"enabled" json:"enabled"`
	Path    string `yaml:"path,omitempty" json:"path,omitempty"`
	Format  string `yaml:"format,omitempty" json:"format,omitempty"` // json, csv
	MaxSize int64  `yaml:"max_size_mb,omitempty" json:"max_size_mb,omitempty"`
}

// ProgressConfig controls progress tracking and reporting.
type ProgressConfig struct {
	ReportIntervalS  int    `yaml:"report_interval_s" json:"report_interval_s"`
	EnableHistorical bool   `yaml:"enable_historical" json:"enable_historical"`
	EnableMetrics    bool   `yaml:"enable_metrics,omitempty" json:"enable_metrics,omitempty"`
	MetricsPath      string `yaml:"metrics_path,omitempty" json:"metrics_path,omitempty"`
}

// CheckpointConfig controls checkpointing behavior.
type CheckpointConfig struct {
	Enabled     bool   `yaml:"enabled" json:"enabled"`
	IntervalS   int    `yaml:"interval_s" json:"interval_s"`
	StorageType string `yaml:"storage_type" json:"storage_type"` // file, memory, database
	StoragePath string `yaml:"storage_path,omitempty" json:"storage_path,omitempty"`
	Compression bool   `yaml:"compression,omitempty" json:"compression,omitempty"`
	MaxFiles    int    `yaml:"max_files,omitempty" json:"max_files,omitempty"`
}

// PartitioningConfig controls data partitioning strategy.
type PartitioningConfig struct {
	Strategy        string `yaml:"strategy" json:"strategy"` // primary_key_range, timestamp, hash, file_size, custom
	PartitionSize   int64  `yaml:"partition_size,omitempty" json:"partition_size,omitempty"`
	PartitionColumn string `yaml:"partition_column,omitempty" json:"partition_column,omitempty"`
	CustomQuery     string `yaml:"custom_query,omitempty" json:"custom_query,omitempty"`
}

// ConditionConfig defines conditional execution rules.
type ConditionConfig struct {
	When string            `yaml:"when,omitempty" json:"when,omitempty"` // expression to evaluate
	Skip bool              `yaml:"skip,omitempty" json:"skip,omitempty"` // skip this stage
	Env  map[string]string `yaml:"env,omitempty" json:"env,omitempty"`   // environment conditions
}

// MonitoringConfig controls comprehensive monitoring behavior
type MonitoringConfig struct {
	Enabled                   bool                     `yaml:"enabled" json:"enabled"`
	MetricsCollectionInterval int                      `yaml:"metrics_collection_interval" json:"metrics_collection_interval"` // seconds
	HealthCheckInterval       int                      `yaml:"health_check_interval" json:"health_check_interval"`             // seconds
	StoragePath               string                   `yaml:"storage_path,omitempty" json:"storage_path,omitempty"`
	RetentionDays             int                      `yaml:"retention_days,omitempty" json:"retention_days,omitempty"`
	BufferSize                int                      `yaml:"buffer_size,omitempty" json:"buffer_size,omitempty"`
	Throttling                ThrottlingConfig         `yaml:"throttling" json:"throttling"`
	ResourceMonitoring        ResourceMonitoringConfig `yaml:"resource_monitoring" json:"resource_monitoring"`
	Metrics                   MetricsConfig            `yaml:"metrics" json:"metrics"`
}

// ThrottlingConfig controls monitoring performance impact
type ThrottlingConfig struct {
	Enabled          bool    `yaml:"enabled" json:"enabled"`
	MaxRatePerSecond int     `yaml:"max_rate_per_second,omitempty" json:"max_rate_per_second,omitempty"`
	SamplingRate     float64 `yaml:"sampling_rate,omitempty" json:"sampling_rate,omitempty"` // 0.0 to 1.0
}

// ResourceMonitoringConfig controls system resource monitoring
type ResourceMonitoringConfig struct {
	Enabled           bool                    `yaml:"enabled" json:"enabled"`
	CheckInterval     int                     `yaml:"check_interval" json:"check_interval"` // seconds
	CPUThreshold      ResourceThreshold       `yaml:"cpu_threshold" json:"cpu_threshold"`
	MemoryThreshold   ResourceThreshold       `yaml:"memory_threshold" json:"memory_threshold"`
	DiskThreshold     ResourceThreshold       `yaml:"disk_threshold" json:"disk_threshold"`
	NetworkMonitoring NetworkMonitoringConfig `yaml:"network_monitoring" json:"network_monitoring"`
}

// ResourceThreshold defines warning and critical thresholds for resources
type ResourceThreshold struct {
	Warning  float64 `yaml:"warning" json:"warning"`   // percentage
	Critical float64 `yaml:"critical" json:"critical"` // percentage
}

// NetworkMonitoringConfig controls network monitoring
type NetworkMonitoringConfig struct {
	Enabled              bool `yaml:"enabled" json:"enabled"`
	TrackBandwidth       bool `yaml:"track_bandwidth,omitempty" json:"track_bandwidth,omitempty"`
	TrackConnectionCount bool `yaml:"track_connection_count,omitempty" json:"track_connection_count,omitempty"`
	TrackLatency         bool `yaml:"track_latency,omitempty" json:"track_latency,omitempty"`
}

// MetricsConfig controls specific metrics collection
type MetricsConfig struct {
	CollectSystemMetrics   bool                 `yaml:"collect_system_metrics" json:"collect_system_metrics"`
	CollectPipelineMetrics bool                 `yaml:"collect_pipeline_metrics" json:"collect_pipeline_metrics"`
	CollectErrorMetrics    bool                 `yaml:"collect_error_metrics" json:"collect_error_metrics"`
	CustomMetrics          []CustomMetricConfig `yaml:"custom_metrics,omitempty" json:"custom_metrics,omitempty"`
}

// CustomMetricConfig allows defining custom metrics
type CustomMetricConfig struct {
	Name        string            `yaml:"name" json:"name"`
	Type        string            `yaml:"type" json:"type"` // counter, gauge, histogram, summary
	Description string            `yaml:"description,omitempty" json:"description,omitempty"`
	Labels      map[string]string `yaml:"labels,omitempty" json:"labels,omitempty"`
}
