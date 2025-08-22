package constants

// Map key constants for configuration and properties
const (
	// Configuration keys
	ConfigKeyProjectID         = "project_id"
	ConfigKeyDataset           = "dataset"
	ConfigKeyTable             = "table"
	ConfigKeyLocation          = "location"
	ConfigKeyCredentialsPath   = "credentials_path"
	ConfigKeyWriteDisposition  = "write_disposition"
	ConfigKeyCreateDisposition = "create_disposition"

	// PostgreSQL configuration keys
	ConfigKeyHost               = "host"
	ConfigKeyPort               = "port"
	ConfigKeyDatabase           = "database"
	ConfigKeyUsername           = "username"
	ConfigKeyPassword           = "password"
	ConfigKeySSLMode            = "ssl_mode"
	ConfigKeyMaxConnections     = "max_connections"
	ConfigKeyConnectionTimeoutS = "connection_timeout_s"
	ConfigKeyQueryTimeoutS      = "query_timeout_s"
	ConfigKeyQuery              = "query"

	// File configuration keys
	ConfigKeyFilePath       = "file_path"
	ConfigKeyDelimiter      = "delimiter"
	ConfigKeyHasHeader      = "has_header"
	ConfigKeyEncoding       = "encoding"
	ConfigKeyBatchSize      = "batch_size"
	ConfigKeySkipEmptyRows  = "skip_empty_rows"
	ConfigKeyQuoteCharacter = "quote_character"
	ConfigKeyQuoteChar      = "quote_char"
	ConfigKeyEscapeChar     = "escape_char"
	ConfigKeyHeader         = "header"
	ConfigKeyCompression    = "compression"
	ConfigKeyBufferSizeMB   = "buffer_size_mb"
	ConfigKeySampleSize     = "sample_size"
	ConfigKeySkipEmptyLines = "skip_empty_lines"
	ConfigKeyTrimSpaces     = "trim_spaces"
	ConfigKeyComment        = "comment"
	ConfigKeySkipLines      = "skip_lines"
	ConfigKeyCustomHeaders  = "custom_headers"

	// Kafka configuration keys
	ConfigKeyBrokers          = "brokers"
	ConfigKeyTopic            = "topic"
	ConfigKeyConsumerGroup    = "consumer_group"
	ConfigKeyPartitionKey     = "partition_key"
	ConfigKeySecurityProtocol = "security_protocol"
	ConfigKeyTimeoutMS        = "timeout_ms"
	ConfigKeySASL             = "sasl"
	ConfigKeySSL              = "ssl"
	ConfigKeyProducer         = "producer"
	ConfigKeyConsumer         = "consumer"

	// SASL configuration keys
	ConfigKeySASLMechanism = "mechanism"
	ConfigKeySASLUsername  = "username"
	ConfigKeySASLPassword  = "password"

	// SSL configuration keys
	ConfigKeySSLEnabled = "enabled"

	// Producer configuration keys
	ConfigKeyProducerAcks        = "acks"
	ConfigKeyProducerCompression = "compression"

	// Consumer configuration keys
	ConfigKeyConsumerAutoOffsetReset  = "auto_offset_reset"
	ConfigKeyConsumerEnableAutoCommit = "enable_auto_commit"

	// Message keys
	MessageKeyKey   = "key"
	MessageKeyValue = "value"

	// Partition property keys
	PartitionKeyEstimatedRows   = "estimated_rows"
	PartitionKeyActualRows      = "actual_rows"
	PartitionKeyTableName       = "table_name"
	PartitionKeyPartitionSize   = "partition_size"
	PartitionKeyTotalPartitions = "total_partitions"
	PartitionKeyStrategy        = "strategy"
	PartitionKeyHashModulo      = "hash_modulo"
	PartitionKeyStartTime       = "start_time"
	PartitionKeyEndTime         = "end_time"
	PartitionKeyInterval        = "interval"
	PartitionKeyDistribution    = "distribution"

	// Analysis keys
	AnalysisKeyTableName                 = "table_name"
	AnalysisKeyColumnName                = "column_name"
	AnalysisKeyConnectorType             = "connector_type"
	AnalysisKeyAnalysis                  = "analysis"
	AnalysisKeyTotalRows                 = "total_rows"
	AnalysisKeyDataRange                 = "data_range"
	AnalysisKeySkewness                  = "skewness"
	AnalysisKeyIsSkewed                  = "is_skewed"
	AnalysisKeyHistogramBins             = "histogram_bins"
	AnalysisKeyRecommendations           = "recommendations"
	AnalysisKeyPartitioningStrategy      = "partitioning_strategy"
	AnalysisKeyRecommendedPartitions     = "recommended_partitions"
	AnalysisKeyPartitionSize             = "partition_size"
	AnalysisKeyReasoning                 = "reasoning"
	AnalysisKeyPartitioningOptions       = "partitioning_options"
	AnalysisKeyType                      = "type"
	AnalysisKeyDescription               = "description"
	AnalysisKeyEstimatedPartitions       = "estimated_partitions"
	AnalysisKeyEstimatedSizePerPartition = "estimated_size_per_partition"

	// Recommendation keys
	RecommendationKeyRecommendedStrategy     = "recommended_strategy"
	RecommendationKeyReasoning               = "reasoning"
	RecommendationKeySizeRecommendations     = "size_recommendations"
	RecommendationKeyCountRecommendations    = "count_recommendations"
	RecommendationKeyOptimalRowsPerPartition = "optimal_rows_per_partition"
	RecommendationKeySmallPartitions         = "small_partitions"
	RecommendationKeyLargePartitions         = "large_partitions"
	RecommendationKeyOptimalMBPerPartition   = "optimal_mb_per_partition"
	RecommendationKeyOptimalCount            = "optimal_count"
	RecommendationKeyMinimumCount            = "minimum_count"
	RecommendationKeyMaximumCount            = "maximum_count"
	RecommendationKeyRecommendedType         = "recommended_type"
	RecommendationKeyRecommendedPartitions   = "recommended_partitions"

	// Optimization keys
	OptimizationKeyOptimizedForSkew      = "optimized_for_skew"
	OptimizationKeySkewnessFactor        = "skewness_factor"
	OptimizationKeyOptimizedForUniform   = "optimized_for_uniform"
	OptimizationKeyUniformityFactor      = "uniformity_factor"
	OptimizationKeyCalculatedOptimalSize = "calculated_optimal_size"
	OptimizationKeyOptimalPartitionCount = "optimal_partition_count"

	// Distribution keys
	DistributionKeyHistogramBins = "histogram_bins"
	DistributionKeyDataRange     = "data_range"

	// Metadata keys
	MetadataKeySerializationFormat      = "serialization_format"
	MetadataKeyStorageType              = "storage_type"
	MetadataKeySASLMechanism            = "sasl_mechanism"
	MetadataKeySASLUsername             = "sasl_username"
	MetadataKeySASLPassword             = "sasl_password"
	MetadataKeySSLEnabled               = "ssl_enabled"
	MetadataKeyProducerAcks             = "producer_acks"
	MetadataKeyProducerCompression      = "producer_compression"
	MetadataKeyConsumerAutoOffsetReset  = "consumer_auto_offset_reset"
	MetadataKeyConsumerEnableAutoCommit = "consumer_enable_auto_commit"

	// Serialization keys
	SerializationKeyCompact     = "compact"
	SerializationKeyCompression = "compression"
)
