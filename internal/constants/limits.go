package constants

// Partition limits
const (
	MaxPartitions          = 1000
	MinPartitions          = 1
	DefaultPartitionSize   = 50000
	MinPartitionSize       = 1000
	MaxPartitionSize       = 1000000
	DefaultPartitionSizeMB = 100
	MinPartitionSizeMB     = 1
	MaxPartitionSizeMB     = 1000
)

// Batch limits
const (
	MaxBatchSize               = 100000
	MinBatchSize               = 1
	DefaultBatchSize           = 10000
	MaxBatchSizeMB             = 1000
	MinBatchSizeMB             = 1
	DefaultBatchSizeMB         = 100
	MaxBatchTimeoutSeconds     = 3600
	MinBatchTimeoutSeconds     = 1
	DefaultBatchTimeoutSeconds = 30
)

// Memory limits
const (
	MaxMemoryUsageMB      = 8192
	MinMemoryUsageMB      = 64
	DefaultMemoryUsageMB  = 1024
	MaxWorkerMemoryMB     = 2048
	MinWorkerMemoryMB     = 128
	DefaultWorkerMemoryMB = 512
)

// Connection limits
const (
	MaxConnections           = 100
	MinConnections           = 1
	DefaultConnections       = 10
	MaxConnectionTimeout     = 300
	MinConnectionTimeout     = 1
	DefaultConnectionTimeout = 30
	MaxIdleConnections       = 10
	MinIdleConnections       = 0
	DefaultIdleConnections   = 5
)

// Retry limits
const (
	MaxRetryAttempts              = 100
	MinRetryAttempts              = 0
	DefaultRetryAttempts          = 3
	MaxRetryDelaySeconds          = 3600
	MinRetryDelaySeconds          = 1
	DefaultRetryDelaySeconds      = 1
	MaxRetryBackoffMultiplier     = 10
	MinRetryBackoffMultiplier     = 1
	DefaultRetryBackoffMultiplier = 2
)

// Timeout limits
const (
	MaxGeneralTimeoutSeconds     = 86400 // 24 hours
	MinGeneralTimeoutSeconds     = 1
	DefaultGeneralTimeoutSeconds = 300
	MaxReadTimeoutSeconds        = 3600
	MinReadTimeoutSeconds        = 1
	DefaultReadTimeoutSeconds    = 60
	MaxWriteTimeoutSeconds       = 3600
	MinWriteTimeoutSeconds       = 1
	DefaultWriteTimeoutSeconds   = 60
)

// File size limits
const (
	MaxFileSizeMB     = 10240 // 10GB
	MinFileSizeMB     = 1
	DefaultFileSizeMB = 100
	MaxSampleSize     = 100000
	MinSampleSize     = 100
	DefaultSampleSize = 10000
)

// String length limits
const (
	MaxIDLength            = 100
	MinIDLength            = 1
	MaxNameLength          = 255
	MinNameLength          = 1
	MaxDescriptionLength   = 1000
	MaxTagLength           = 50
	MaxTagsCount           = 20
	MaxPropertyKeyLength   = 100
	MaxPropertyValueLength = 1000
)

// Array limits
const (
	MaxStagesCount      = 100
	MinStagesCount      = 1
	MaxInputsCount      = 10
	MaxOutputsCount     = 10
	MaxColumnsCount     = 1000
	MaxIndexesCount     = 100
	MaxPrimaryKeysCount = 10
)

// Histogram limits
const (
	MaxHistogramBins     = 1000
	MinHistogramBins     = 2
	DefaultHistogramBins = 20
	MaxSkewThreshold     = 1.0
	MinSkewThreshold     = 0.0
	DefaultSkewThreshold = 0.8
)

// Circuit breaker limits
const (
	MaxFailureThreshold                 = 100
	MinFailureThreshold                 = 1
	DefaultFailureThreshold             = 5
	MaxCircuitBreakerTimeoutSeconds     = 3600
	MinCircuitBreakerTimeoutSeconds     = 1
	DefaultCircuitBreakerTimeoutSeconds = 60
)

// Error threshold limits
const (
	MaxErrorThresholdPercent     = 100.0
	MinErrorThresholdPercent     = 0.0
	DefaultErrorThresholdPercent = 5.0
	MaxConsecutiveErrors         = 100
	MinConsecutiveErrors         = 1
	DefaultConsecutiveErrors     = 3
	MaxErrorWindowSeconds        = 3600
	MinErrorWindowSeconds        = 1
	DefaultErrorWindowSeconds    = 60
)

// Checkpoint limits
const (
	MaxCheckpointRetentionDays     = 365
	MinCheckpointRetentionDays     = 1
	DefaultCheckpointRetentionDays = 30
)

// Progress reporting limits
const (
	MaxProgressHistoryCount     = 10000
	MinProgressHistoryCount     = 1
	DefaultProgressHistoryCount = 1000
)

// Daemon limits
const (
	MaxDaemonPort          = 65535
	MinDaemonPort          = 1024
	DefaultDaemonPort      = 8080
	MaxDaemonWorkers       = 100
	MinDaemonWorkers       = 1
	DefaultDaemonWorkers   = 10
	MaxDaemonQueueSize     = 10000
	MinDaemonQueueSize     = 1
	DefaultDaemonQueueSize = 1000
)

// Throughput and performance constants
const (
	DefaultThroughputRPS    = 10000 // Default records per second
	MinThroughputRPS        = 1
	MaxThroughputRPS        = 1000000
	DefaultBatchesPerSecond = 10 // Default batches per second
	MinBatchesPerSecond     = 1
	MaxBatchesPerSecond     = 100
	DefaultRecordSizeKB     = 1 // Default record size in KB
	MinRecordSizeKB         = 0.1
	MaxRecordSizeKB         = 100
	DefaultRecordsPerMB     = 1000 // Default records per MB
	MinRecordsPerMB         = 1
	MaxRecordsPerMB         = 100000
)

// Monitoring limits
const (
	MaxMetricsRetentionDays          = 90
	MinMetricsRetentionDays          = 1
	DefaultMetricsRetentionDays      = 7
	MaxMetricsCollectionInterval     = 3600 // 1 hour
	MinMetricsCollectionInterval     = 1    // 1 second
	DefaultMetricsCollectionInterval = 60   // 1 minute
	MaxHealthCheckInterval           = 3600
	MinHealthCheckInterval           = 5
	DefaultHealthCheckInterval       = 30
	MaxMetricsBufferSize             = 100000
	MinMetricsBufferSize             = 100
	DefaultMetricsBufferSize         = 10000
	MaxThrottleRate                  = 1000
	MinThrottleRate                  = 1
	DefaultThrottleRate              = 100
)

// Resource monitoring limits
const (
	MaxCPUThresholdPercent        = 100.0
	MinCPUThresholdPercent        = 0.0
	DefaultCPUThresholdPercent    = 80.0
	MaxMemoryThresholdPercent     = 100.0
	MinMemoryThresholdPercent     = 0.0
	DefaultMemoryThresholdPercent = 85.0
	MaxDiskThresholdPercent       = 100.0
	MinDiskThresholdPercent       = 0.0
	DefaultDiskThresholdPercent   = 90.0
)

// Estimation and calculation constants
const (
	DefaultEstimationFactor   = 1.0 // Default estimation factor
	MinEstimationFactor       = 0.1
	MaxEstimationFactor       = 10.0
	DefaultSkewnessAdjustment = 0.7 // Adjustment factor for skewed data
	MinSkewnessAdjustment     = 0.1
	MaxSkewnessAdjustment     = 1.0
	DefaultMinimumTimeSeconds = 1 // Minimum estimated time in seconds
	MaxMinimumTimeSeconds     = 3600
)

// Logging and buffer constants
const (
	DefaultLogBufferSize = 1000 // Default log buffer size
	MinLogBufferSize     = 100
	MaxLogBufferSize     = 10000
	DefaultLogTailLines  = 100 // Default number of log lines to show
	MinLogTailLines      = 1
	MaxLogTailLines      = 10000
)

// Random generation constants
const (
	DefaultRandomRange = 10000 // Default range for random number generation
	MinRandomRange     = 1
	MaxRandomRange     = 1000000
)

// Progress and monitoring constants
const (
	DefaultProgressIntervalSeconds   = 5 // Default progress update interval in seconds
	MinProgressIntervalSeconds       = 1
	MaxProgressIntervalSeconds       = 60
	DefaultCheckpointIntervalSeconds = 30 // Default checkpoint save interval in seconds
	MinCheckpointIntervalSeconds     = 5
	MaxCheckpointIntervalSeconds     = 300
)

// File permission constants
const (
	DefaultDirPermission  = 0755 // Default directory permission (rwxr-xr-x)
	DefaultFilePermission = 0644 // Default file permission (rw-r--r--)
)

// Additional default values
const (
	DefaultRetryDelayMilliseconds = 100 // Default retry delay in milliseconds
)
