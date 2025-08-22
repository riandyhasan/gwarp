package constants

// Error messages for configuration validation
const (
	ErrorConfigRequired       = "configuration is required"
	ErrorPipelineRequired     = "pipeline configuration is required"
	ErrorStageRequired        = "stage configuration is required"
	ErrorConnectorRequired    = "connector configuration is required"
	ErrorInvalidConnectorType = "invalid connector type"
	ErrorInvalidStageType     = "invalid stage type"
	ErrorMissingRequiredField = "missing required field"
	ErrorInvalidValue         = "invalid value"
	ErrorFileNotFound         = "file not found"
	ErrorFileNotReadable      = "file not readable"
	ErrorInvalidYAML          = "invalid YAML format"
)

// Error messages for pipeline execution
const (
	ErrorPipelineNotFound       = "pipeline not found"
	ErrorPipelineAlreadyRunning = "pipeline is already running"
	ErrorPipelineNotRunning     = "pipeline is not running"
	ErrorStageNotFound          = "stage not found"
	ErrorStageNotInitialized    = "stage not initialized"
	ErrorStageNotRunning        = "stage not running"
	ErrorInvalidStageTransition = "invalid stage transition"
	ErrorBatchProcessingFailed  = "batch processing failed"
	ErrorCheckpointFailed       = "checkpoint operation failed"
	ErrorRecoveryFailed         = "recovery operation failed"
)

// Error messages for connectors
const (
	ErrorClientRequired            = "client is required"
	ErrorConnectionFailed          = "connection failed"
	ErrorAuthenticationFailed      = "authentication failed"
	ErrorAuthorizationFailed       = "authorization failed"
	ErrorQueryFailed               = "query execution failed"
	ErrorTableNotFound             = "table not found"
	ErrorColumnNotFound            = "column not found"
	ErrorSchemaDetectionFailed     = "schema detection failed"
	ErrorDataReadFailed            = "data read failed"
	ErrorDataWriteFailed           = "data write failed"
	ErrorPartitionSpecRequired     = "partition specification is required"
	ErrorInvalidPartitionType      = "invalid partition type"
	ErrorInvalidPartitionSize      = "invalid partition size"
	ErrorPartitionGenerationFailed = "partition generation failed"
)

// Error messages for database operations
const (
	ErrorDatabaseConnectionFailed  = "database connection failed"
	ErrorDatabaseQueryFailed       = "database query failed"
	ErrorDatabaseTransactionFailed = "database transaction failed"
	ErrorDatabaseRollbackFailed    = "database rollback failed"
	ErrorDatabaseCommitFailed      = "database commit failed"
	ErrorDatabaseTimeout           = "database operation timeout"
	ErrorDatabaseConnectionPool    = "database connection pool error"
)

// Error messages for file operations
const (
	ErrorFileOpenFailed       = "failed to open file"
	ErrorFileReadFailed       = "failed to read file"
	ErrorFileWriteFailed      = "failed to write file"
	ErrorFileCloseFailed      = "failed to close file"
	ErrorFilePermissionDenied = "file permission denied"
	ErrorFileAlreadyExists    = "file already exists"
	ErrorFileCorrupted        = "file is corrupted"
	ErrorFilePathRequired     = "file path is required"
	ErrorFileNotAccessible    = "file not accessible"
)

// Error messages for network operations
const (
	ErrorNetworkTimeout          = "network timeout"
	ErrorNetworkConnectionFailed = "network connection failed"
	ErrorNetworkUnreachable      = "network unreachable"
	ErrorNetworkDNSFailed        = "DNS resolution failed"
	ErrorNetworkSSLFailed        = "SSL/TLS handshake failed"
	ErrorNetworkRateLimit        = "rate limit exceeded"
)

// Error messages for validation
const (
	ErrorValidationFailed     = "validation failed"
	ErrorInvalidFormat        = "invalid format"
	ErrorInvalidRange         = "value out of range"
	ErrorInvalidType          = "invalid type"
	ErrorRequiredFieldMissing = "required field missing"
	ErrorDuplicateValue       = "duplicate value"
	ErrorInvalidEnumValue     = "invalid enum value"
)

// Error messages for CLI operations
const (
	ErrorCommandNotFound              = "command not found"
	ErrorInvalidFlag                  = "invalid flag"
	ErrorMissingFlag                  = "missing required flag"
	ErrorInvalidArgument              = "invalid argument"
	ErrorTooManyArguments             = "too many arguments"
	ErrorInsufficientArguments        = "insufficient arguments"
	ErrorPipelineIDRequired           = "pipeline ID is required"
	ErrorResumeNotPossible            = "resume not possible"
	ErrorResumeFailed                 = "resume failed"
	ErrorSetupFailed                  = "failed to setup resume command"
	ErrorConfigManagerFailed          = "failed to create config manager"
	ErrorConnectorRegistryFailed      = "failed to register connectors"
	ErrorStageManagerFailed           = "failed to create stage manager"
	ErrorPipelineEngineFailed         = "failed to create pipeline engine"
	ErrorCheckpointStoreFailed        = "failed to create checkpoint store"
	ErrorCheckpointManagerFailed      = "failed to create checkpoint manager"
	ErrorRecoveryCheckFailed          = "recovery check failed"
	ErrorCheckpointMissingConfig      = "checkpoint missing pipeline configuration"
	ErrorPipelineRecreationFailed     = "failed to recreate pipeline"
	ErrorPipelineStateRestoreFailed   = "failed to restore pipeline state"
	ErrorStageNotFoundInPipeline      = "stage not found in current pipeline"
	ErrorStageRestoreFailed           = "failed to restore stage"
	ErrorStageStatusRestoreFailed     = "failed to restore stage status"
	ErrorPartitionStatesRestoreFailed = "failed to restore partition states"
	ErrorPartitionRestoreFailed       = "failed to restore partition"
	ErrorOffsetsRestoreFailed         = "failed to restore offsets"
	ErrorOffsetRestoreFailed          = "failed to restore offset"
	ErrorProgressRestoreFailed        = "failed to restore progress counters"
	ErrorProcessedRecordsSetFailed    = "failed to set processed records"
	ErrorFailedRecordsSetFailed       = "failed to set failed records"
	ErrorPartitionStatusSetFailed     = "failed to set partition status"
	ErrorOffsetSetFailed              = "failed to set offset"
	ErrorCheckpointDeleteFailed       = "failed to delete checkpoint"
	ErrorRecoveryStatusCheckFailed    = "failed to check recovery status"
	ErrorPipelineCannotRecover        = "Pipeline cannot be recovered"
)

// Status strings for stage restoration
const (
	StageStatusInitialized = "initialized"
	StageStatusStarting    = "starting"
	StageStatusRunning     = "running"
	StageStatusStopping    = "stopping"
	StageStatusStopped     = "stopped"
	StageStatusFailed      = "failed"
	StageStatusCompleted   = "completed"
)

// Partition status strings
const (
	PartitionStatusCompleted = "completed"
	PartitionStatusFailed    = "failed"
	PartitionStatusRunning   = "running"
	PartitionStatusPending   = "pending"
	PartitionStatusSkipped   = "skipped"
	PartitionStatusRetrying  = "retrying"
)

// Error messages for monitoring
const (
	ErrorMonitoringInitFailed     = "monitoring initialization failed"
	ErrorMetricsCollectionFailed  = "metrics collection failed"
	ErrorHealthCheckFailed        = "health check failed"
	ErrorMetricsStorageFailed     = "metrics storage failed"
	ErrorMetricsLoadFailed        = "metrics load failed"
	ErrorInvalidMetricsInterval   = "invalid metrics collection interval"
	ErrorInvalidThrottleRate      = "invalid throttle rate"
	ErrorResourceMonitoringFailed = "resource monitoring failed"
	ErrorMetricsBufferFull        = "metrics buffer is full"
	ErrorHealthCheckTimeout       = "health check timeout"
)

// Offset keys
const (
	OffsetKeyLastOffset = "last_offset"
)

// UI messages for resume command
const (
	MessageResumingPipeline           = "Resuming pipeline: %s"
	MessageResettingCheckpoint        = "Resetting checkpoint for pipeline: %s"
	MessageWarningDeleteCheckpoint    = "Warning: Failed to delete checkpoint: %v"
	MessageCheckpointReset            = "Checkpoint reset. Please run 'gwarp migrate' to start fresh."
	MessageRecoveryInfoHeader         = "=== Recovery Information ==="
	MessagePipelineID                 = "Pipeline ID: %s"
	MessageRecoveryStatus             = "Recovery Status: "
	MessageRecoverable                = "✓ RECOVERABLE"
	MessageNotRecoverable             = "✗ NOT RECOVERABLE"
	MessageLastProgress               = "Last Progress: %.1f%% (%d records processed)"
	MessageLastUpdated                = "Last Updated: %s"
	MessageRecoverableStages          = "Recoverable Stages: %d"
	MessageWarnings                   = "\nWarnings:"
	MessageWarningPrefix              = "  ⚠ %s"
	MessageWarningStageNotFound       = "Warning: Stage %s in checkpoint not found in current pipeline"
	MessageRestoringState             = "Restoring state for stage: %s (processed: %d records)"
	MessageRestoringStageStatus       = "Restoring stage status: %s -> %s"
	MessageWouldSetStageStatus        = "Would set stage status to: %s"
	MessageRestoringPartitionStates   = "Restoring partition states for stage: %s (completed: %d, failed: %d)"
	MessageRestoringPartition         = "Restoring partition %s: status=%s"
	MessageRestoringLastOffset        = "Restoring last offset for stage: %s"
	MessageRestoringOffset            = "Restoring offset %s: %v"
	MessageRestoringProgressCounters  = "Restoring progress counters for stage %s: processed=%d, failed=%d"
	MessageResumingMigration          = "Resuming migration: %s"
	MessageFromCheckpoint             = "From checkpoint: %s"
	MessageCurrentProgress            = "Current progress: %.1f%%"
	MessageMigrationCompleted         = "\n✓ Migration resumed and completed successfully!"
	MessageResumeDuration             = "Resume duration: %v"
	MessageTotalRecordsProcessed      = "Total records processed: %d"
	MessageAverageThroughput          = "Average throughput: %.0f records/sec"
	MessageResumingDaemonMode         = "Resuming migration in daemon mode: %s"
	MessageUseStatusCommand           = "Use 'gwarp status %s' to check progress"
	MessageWarningAutoSave            = "Warning: Failed to enable auto-save: %v"
	MessageMigrationResumedBackground = "Migration resumed in background"
	MessageMigrationFailed            = "Migration failed: %v"
	MessageProgressFormat             = "\rProgress: %d/%d records (%.1f%%) | %.0f rec/s | ETA: %s"
)

// Error messages for daemon operations
const (
	ErrorDaemonNotRunning     = "daemon is not running"
	ErrorDaemonAlreadyRunning = "daemon is already running"
	ErrorDaemonStartFailed    = "failed to start daemon"
	ErrorDaemonStopFailed     = "failed to stop daemon"
	ErrorDaemonRestartFailed  = "failed to restart daemon"
	ErrorDaemonStatusFailed   = "failed to get daemon status"
	ErrorDaemonLogsFailed     = "failed to get daemon logs"
)

// Error messages for checkpoint operations
const (
	ErrorCheckpointNotFound        = "checkpoint not found"
	ErrorCheckpointCorrupted       = "checkpoint is corrupted"
	ErrorCheckpointVersionMismatch = "checkpoint version mismatch"
	ErrorCheckpointStorageFailed   = "checkpoint storage operation failed"
	ErrorCheckpointRestoreFailed   = "checkpoint restore failed"
)

// Error messages for batch operations
const (
	ErrorBatchEmpty                 = "batch is empty"
	ErrorBatchTooLarge              = "batch is too large"
	ErrorBatchProcessingTimeout     = "batch processing timeout"
	ErrorBatchSerializationFailed   = "batch serialization failed"
	ErrorBatchDeserializationFailed = "batch deserialization failed"
)

// Error messages for partitioning
const (
	ErrorPartitionNotFound       = "partition not found"
	ErrorPartitionOverlap        = "partition overlap detected"
	ErrorPartitionInvalidRange   = "invalid partition range"
	ErrorPartitionSizeTooSmall   = "partition size too small"
	ErrorPartitionSizeTooLarge   = "partition size too large"
	ErrorPartitionCountExceeded  = "partition count exceeded"
	ErrorPartitionAnalysisFailed = "partition analysis failed"
)

// Error messages for error recovery
const (
	ErrorRecoveryStrategyNotFound = "recovery strategy not found"
	ErrorRetryPolicyNotFound      = "retry policy not found"
	ErrorMaxRetriesExceeded       = "maximum retries exceeded"
	ErrorCircuitBreakerOpen       = "circuit breaker is open"
	ErrorThresholdExceeded        = "error threshold exceeded"
	ErrorFallbackFailed           = "fallback operation failed"
)
