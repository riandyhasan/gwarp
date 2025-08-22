package monitoring

import (
	"context"
	"time"

	"github.com/riandyhasan/gwarp/pkg/types"
)

//go:generate mockery --name=MetricsCollector --output=./mocks
type MetricsCollector interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	CollectMetrics(ctx context.Context) (*MetricsSnapshot, error)
	RegisterCustomMetric(metric CustomMetric) error
	GetMetric(name string) (interface{}, error)
	GetAllMetrics() map[string]interface{}
}

//go:generate mockery --name=HealthChecker --output=./mocks
type HealthChecker interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	CheckHealth(ctx context.Context) (*HealthStatus, error)
	RegisterHealthCheck(name string, checker HealthCheckFunc) error
	GetHealthStatus() *HealthStatus
	IsHealthy() bool
}

//go:generate mockery --name=ResourceMonitor --output=./mocks
type ResourceMonitor interface {
	GetCPUUsage() (float64, error)
	GetMemoryUsage() (*MemoryUsage, error)
	GetDiskUsage() (*DiskUsage, error)
	GetNetworkStats() (*NetworkStats, error)
	CheckResourceThresholds(thresholds ResourceThresholds) (*ResourceStatus, error)
}

//go:generate mockery --name=MetricsStorage --output=./mocks
type MetricsStorage interface {
	Store(ctx context.Context, snapshot *MetricsSnapshot) error
	Load(ctx context.Context, timeRange TimeRange) ([]*MetricsSnapshot, error)
	LoadLatest(ctx context.Context) (*MetricsSnapshot, error)
	Cleanup(ctx context.Context, retentionDays int) error
	GetStorageInfo() (*StorageInfo, error)
}

//go:generate mockery --name=MonitoringManager --output=./mocks
type MonitoringManager interface {
	Initialize(ctx context.Context, config *types.MonitoringConfig) error
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	GetMetricsSnapshot(ctx context.Context) (*MetricsSnapshot, error)
	GetHealthStatus(ctx context.Context) (*HealthStatus, error)
	RegisterPipelineMonitor(pipelineID string, monitor PipelineMonitor) error
	GetPipelineMetrics(pipelineID string) (*PipelineMetrics, error)
}

//go:generate mockery --name=PipelineMonitor --output=./mocks
type PipelineMonitor interface {
	RecordPipelineStart(pipelineID string)
	RecordPipelineComplete(pipelineID string, duration time.Duration)
	RecordPipelineError(pipelineID string, err error)
	RecordStageProgress(stageID string, processed, failed int64)
	RecordThroughput(recordsPerSecond float64)
	GetPipelineMetrics() *PipelineMetrics
}

// HealthCheckFunc defines a function that performs a health check
//
// Params:
// - ctx: context for cancellation and timeout
//
// Return:
// - error: nil if healthy, error describing the problem if unhealthy
type HealthCheckFunc func(ctx context.Context) error

// CustomMetric represents a user-defined metric
type CustomMetric interface {
	GetName() string
	GetType() string
	GetValue() interface{}
	GetLabels() map[string]string
	Update(value interface{}) error
}

// MetricsSnapshot represents a point-in-time collection of all metrics
type MetricsSnapshot struct {
	Timestamp       time.Time                   `json:"timestamp"`
	PipelineMetrics map[string]*PipelineMetrics `json:"pipeline_metrics"`
	SystemMetrics   *SystemMetrics              `json:"system_metrics"`
	ErrorMetrics    *ErrorMetrics               `json:"error_metrics"`
	CustomMetrics   map[string]interface{}      `json:"custom_metrics"`
	HealthStatus    *HealthStatus               `json:"health_status"`
}

// PipelineMetrics contains metrics for a specific pipeline
type PipelineMetrics struct {
	PipelineID       string                   `json:"pipeline_id"`
	Status           string                   `json:"status"`
	StartTime        time.Time                `json:"start_time"`
	EndTime          *time.Time               `json:"end_time,omitempty"`
	Duration         time.Duration            `json:"duration"`
	TotalRecords     int64                    `json:"total_records"`
	ProcessedRecords int64                    `json:"processed_records"`
	FailedRecords    int64                    `json:"failed_records"`
	ThroughputRPS    float64                  `json:"throughput_rps"`
	StageMetrics     map[string]*StageMetrics `json:"stage_metrics"`
	ErrorCount       int64                    `json:"error_count"`
	LastErrorTime    *time.Time               `json:"last_error_time,omitempty"`
}

// StageMetrics contains metrics for a specific stage
type StageMetrics struct {
	StageID          string        `json:"stage_id"`
	Status           string        `json:"status"`
	ProcessedRecords int64         `json:"processed_records"`
	FailedRecords    int64         `json:"failed_records"`
	Duration         time.Duration `json:"duration"`
	ThroughputRPS    float64       `json:"throughput_rps"`
}

// SystemMetrics contains system-level performance metrics
type SystemMetrics struct {
	CPUUsage     float64       `json:"cpu_usage"`
	MemoryUsage  *MemoryUsage  `json:"memory_usage"`
	DiskUsage    *DiskUsage    `json:"disk_usage"`
	NetworkStats *NetworkStats `json:"network_stats"`
	Timestamp    time.Time     `json:"timestamp"`
}

// MemoryUsage represents memory utilization information
type MemoryUsage struct {
	TotalBytes     uint64  `json:"total_bytes"`
	UsedBytes      uint64  `json:"used_bytes"`
	AvailableBytes uint64  `json:"available_bytes"`
	UsagePercent   float64 `json:"usage_percent"`
}

// DiskUsage represents disk utilization information
type DiskUsage struct {
	TotalBytes     uint64  `json:"total_bytes"`
	UsedBytes      uint64  `json:"used_bytes"`
	AvailableBytes uint64  `json:"available_bytes"`
	UsagePercent   float64 `json:"usage_percent"`
	Path           string  `json:"path"`
}

// NetworkStats represents network utilization information
type NetworkStats struct {
	BytesReceived    uint64  `json:"bytes_received"`
	BytesSent        uint64  `json:"bytes_sent"`
	PacketsReceived  uint64  `json:"packets_received"`
	PacketsSent      uint64  `json:"packets_sent"`
	ConnectionCount  int     `json:"connection_count"`
	BandwidthUsed    float64 `json:"bandwidth_used"` // MB/s
	AverageLatencyMS float64 `json:"average_latency_ms"`
}

// ErrorMetrics contains error-related metrics
type ErrorMetrics struct {
	TotalErrors       int64            `json:"total_errors"`
	ErrorsByType      map[string]int64 `json:"errors_by_type"`
	ErrorsBySeverity  map[string]int64 `json:"errors_by_severity"`
	RecoveredErrors   int64            `json:"recovered_errors"`
	UnrecoveredErrors int64            `json:"unrecovered_errors"`
	LastErrorTime     *time.Time       `json:"last_error_time,omitempty"`
	ErrorRate         float64          `json:"error_rate"` // errors per second
}

// HealthStatus represents the overall health of the system
type HealthStatus struct {
	Status          string                      `json:"status"` // healthy, degraded, unhealthy
	Timestamp       time.Time                   `json:"timestamp"`
	ComponentHealth map[string]*ComponentHealth `json:"component_health"`
	ResourceStatus  *ResourceStatus             `json:"resource_status"`
	OverallMessage  string                      `json:"overall_message"`
}

// ComponentHealth represents the health of a specific component
type ComponentHealth struct {
	Name       string    `json:"name"`
	Status     string    `json:"status"` // healthy, degraded, unhealthy
	Message    string    `json:"message,omitempty"`
	LastCheck  time.Time `json:"last_check"`
	CheckCount int64     `json:"check_count"`
	ErrorCount int64     `json:"error_count"`
}

// ResourceStatus represents resource usage status relative to thresholds
type ResourceStatus struct {
	CPU    *ThresholdStatus `json:"cpu"`
	Memory *ThresholdStatus `json:"memory"`
	Disk   *ThresholdStatus `json:"disk"`
}

// ThresholdStatus represents status relative to warning/critical thresholds
type ThresholdStatus struct {
	Value    float64 `json:"value"`
	Status   string  `json:"status"` // normal, warning, critical
	Warning  float64 `json:"warning"`
	Critical float64 `json:"critical"`
}

// ResourceThresholds defines warning and critical thresholds for resources
type ResourceThresholds struct {
	CPU    ResourceThreshold `json:"cpu"`
	Memory ResourceThreshold `json:"memory"`
	Disk   ResourceThreshold `json:"disk"`
}

// ResourceThreshold defines warning and critical values for a resource
type ResourceThreshold struct {
	Warning  float64 `json:"warning"`
	Critical float64 `json:"critical"`
}

// TimeRange represents a time period for querying metrics
type TimeRange struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

// StorageInfo provides information about metrics storage
type StorageInfo struct {
	TotalFiles     int        `json:"total_files"`
	TotalSizeBytes int64      `json:"total_size_bytes"`
	OldestEntry    *time.Time `json:"oldest_entry,omitempty"`
	NewestEntry    *time.Time `json:"newest_entry,omitempty"`
	StoragePath    string     `json:"storage_path"`
}
