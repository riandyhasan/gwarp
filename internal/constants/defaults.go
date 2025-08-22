package constants

// Time format constants
const (
	// Standard time formats
	TimeFormatRFC3339  = "2006-01-02T15:04:05Z07:00"
	TimeFormatDateTime = "2006-01-02 15:04:05"
	TimeFormatDate     = "2006-01-02"
	TimeFormatTime     = "15:04:05"
	TimeFormatISO8601  = "2006-01-02T15:04:05.000Z"
	TimeFormatLog      = "2006/01/02 15:04:05"
	TimeFormatCompact  = "20060102150405"
	TimeFormatHuman    = "Jan 02, 2006 15:04:05"
)

// HTTP and network constants
const (
	// Default HTTP settings
	DefaultHTTPTimeoutSeconds = 5
	DefaultHTTPPort           = 8080
	DefaultHTTPHost           = "localhost"
	DefaultHTTPBaseURL        = "http://localhost:8080"

	// HTTP status codes
	HTTPStatusOK = 200

	// API endpoints
	APIStatusEndpoint = "/api/status"
	APILogsEndpoint   = "/api/logs"
)

// File and path constants
const (
	// Default file paths
	DefaultCheckpointDir = "./checkpoints"
	DefaultLogFile       = "logs.txt"
	DefaultConfigDir     = "./configs"

	// File extensions
	FileExtensionYAML = ".yaml"
	FileExtensionJSON = ".json"
	FileExtensionTXT  = ".txt"
	FileExtensionLOG  = ".log"
)

// Memory and size constants
const (
	// Memory size constants (in bytes)
	BytesPerKB = 1024
	BytesPerMB = 1024 * 1024
	BytesPerGB = 1024 * 1024 * 1024

	// Default memory sizes
	DefaultRecordSizeBytes = 1024 // 1KB per record
	DefaultRowSizeBytes    = 1024 // 1KB per row

	// Memory limits
	MaxMemoryLimitMB = 8192 // 8GB
	MinMemoryLimitMB = 64   // 64MB
)

// Calculation constants
const (
	// Percentage calculations
	PercentageMultiplier = 100.0

	// Skew factor for partitioning
	DefaultSkewFactor = 1.5

	// Estimation constants
	DefaultEstimatedRows  = 1000000 // 1M rows for estimation
	DefaultPartitionCount = 15      // Default partition count

	// Time window parsing
	TimeWindowHourSuffix = "h"
	TimeWindowDaySuffix  = "d"
)

// Error and validation constants
const (
	// Error thresholds
	MaxErrorPercentage = 100.0
	MinErrorPercentage = 0.0

	// Timeout values
	DefaultTimeoutSeconds = 30
	MaxTimeoutSeconds     = 3600
	MinTimeoutSeconds     = 1
)

// Database and query constants
const (
	// SQL query templates
	QueryMinMaxTemplate = "SELECT MIN(%s), MAX(%s) FROM %s"
	QueryCountTemplate  = "SELECT COUNT(*) FROM %s WHERE %s >= $1 AND %s < $2"

	// Database limits
	MaxQueryTimeoutSeconds     = 300
	MinQueryTimeoutSeconds     = 1
	DefaultQueryTimeoutSeconds = 60
)

// Compression and encoding constants
const (
	// Compression types
	CompressionNone = "none"
	CompressionGzip = "gzip"
	CompressionZip  = "zip"

	// Encoding types
	EncodingUTF8  = "utf-8"
	EncodingASCII = "ascii"
)

// Progress and monitoring constants
const (
	// Monitoring thresholds
	DefaultHealthCheckIntervalSeconds = 30
	DefaultMetricsIntervalSeconds     = 60
	DefaultMetricsStorePath           = "./metrics"
	DefaultMetricsFilePrefix          = "metrics"
	DefaultHealthCheckTimeout         = 5
	DefaultResourceCheckInterval      = 15
)

// Monitoring status constants
const (
	MonitoringStatusHealthy   = "healthy"
	MonitoringStatusDegraded  = "degraded"
	MonitoringStatusUnhealthy = "unhealthy"
	MonitoringStatusUnknown   = "unknown"
)

// Metric types
const (
	MetricTypeCounter   = "counter"
	MetricTypeGauge     = "gauge"
	MetricTypeHistogram = "histogram"
	MetricTypeSummary   = "summary"
)

// String and text constants
const (
	// Default strings
	DefaultEmptyString = ""
	DefaultSeparator   = ","
	DefaultDelimiter   = ","
	DefaultQuoteChar   = "\""
	DefaultEscapeChar  = "\\"

	// Text limits
	MaxStringLength = 1000
	MinStringLength = 1
)

// Numeric constants
const (
	// Common numeric values
	Zero     = 0
	One      = 1
	Two      = 2
	Ten      = 10
	Hundred  = 100
	Thousand = 1000
	Million  = 1000000

	// Float constants
	ZeroFloat    = 0.0
	OneFloat     = 1.0
	HundredFloat = 100.0
)

// Kafka constants
const (
	DefaultKafkaBroker           = "localhost:9092"
	DefaultKafkaConsumerGroup    = "gwarp-consumer"
	DefaultKafkaSecurityProtocol = "PLAINTEXT"
	DefaultKafkaTimeoutMS        = 5000
)
