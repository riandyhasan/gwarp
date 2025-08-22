package mapping

// Connector Type Constants
const (
	ConnectorTypePostgres = "postgres"
	ConnectorTypeBigQuery = "bigquery"
	ConnectorTypeCSV      = "csv"
	ConnectorTypeKafka    = "kafka"
	ConnectorTypeRestAPI  = "restapi"
)

// Mapping Configuration Constants
const (
	MappingConfigVersion = "1.0"
	DefaultMappingDir    = "mappings"
	MappingFileExtension = ".mapping.yaml"
)

// Type Mapping Constants - PostgreSQL to BigQuery
const (
	PostgresTypeBigint          = "bigint"
	PostgresTypeInteger         = "integer"
	PostgresTypeSmallint        = "smallint"
	PostgresTypeSerial          = "serial"
	PostgresTypeBigserial       = "bigserial"
	PostgresTypeNumeric         = "numeric"
	PostgresTypeReal            = "real"
	PostgresTypeDoublePrecision = "double precision"
	PostgresTypeText            = "text"
	PostgresTypeVarchar         = "character varying"
	PostgresTypeChar            = "character"
	PostgresTypeBoolean         = "boolean"
	PostgresTypeDate            = "date"
	PostgresTypeTimestamp       = "timestamp"
	PostgresTypeTimestamptz     = "timestamptz"
	PostgresTypeTime            = "time"
	PostgresTypeTimetz          = "timetz"
	PostgresTypeInterval        = "interval"
	PostgresTypeUUID            = "uuid"
	PostgresTypeJson            = "json"
	PostgresTypeJsonb           = "jsonb"
	PostgresTypeBytea           = "bytea"
)

// BigQuery Type Constants
const (
	BigQueryTypeInt64      = "INT64"
	BigQueryTypeFloat64    = "FLOAT64"
	BigQueryTypeNumeric    = "NUMERIC"
	BigQueryTypeBignumeric = "BIGNUMERIC"
	BigQueryTypeString     = "STRING"
	BigQueryTypeBool       = "BOOL"
	BigQueryTypeBytes      = "BYTES"
	BigQueryTypeDate       = "DATE"
	BigQueryTypeDatetime   = "DATETIME"
	BigQueryTypeTime       = "TIME"
	BigQueryTypeTimestamp  = "TIMESTAMP"
	BigQueryTypeStruct     = "STRUCT"
	BigQueryTypeArray      = "ARRAY"
	BigQueryTypeJSON       = "JSON"
	BigQueryTypeGeography  = "GEOGRAPHY"
)

// Validation Severity Constants
const (
	SeverityInfo     = "info"
	SeverityWarning  = "warning"
	SeverityError    = "error"
	SeverityCritical = "critical"
)

// Risk Level Constants
const (
	RiskLevelLow      = "low"
	RiskLevelMedium   = "medium"
	RiskLevelHigh     = "high"
	RiskLevelCritical = "critical"
)

// Transformation Constants
const (
	TransformNone      = "none"
	TransformUpperCase = "uppercase"
	TransformLowerCase = "lowercase"
	TransformTrim      = "trim"
	TransformConcat    = "concat"
	TransformSplit     = "split"
	TransformDefault   = "default"
	TransformCustom    = "custom"
)

// Handle Nulls Options
const (
	HandleNullsKeep    = "keep"
	HandleNullsReplace = "replace"
	HandleNullsDrop    = "drop"
	HandleNullsError   = "error"
)

// Action Constants
const (
	ActionMap       = "map"
	ActionDrop      = "drop"
	ActionTransform = "transform"
	ActionMerge     = "merge"
	ActionSplit     = "split"
	ActionDefault   = "default"
)

// Rule Type Constants
const (
	RuleTypeAutomatic = "automatic"
	RuleTypeExplicit  = "explicit"
	RuleTypeField     = "field"
	RuleTypeTable     = "table"
	RuleTypeType      = "type"
)

// Error Message Constants
const (
	ErrorUnsupportedConnectorPair = "unsupported connector pair"
	ErrorInvalidMappingConfig     = "invalid mapping configuration"
	ErrorSchemaValidationFailed   = "schema validation failed"
	ErrorTypeConversionFailed     = "type conversion failed"
	ErrorFieldMappingFailed       = "field mapping failed"
	ErrorIncompatibleSchema       = "incompatible schema"
	ErrorMappingConfigNotFound    = "mapping configuration not found"
	ErrorInvalidSourceSchema      = "invalid source schema"
	ErrorInvalidTargetType        = "invalid target connector type"
	ErrorDataLossDetected         = "potential data loss detected"
	ErrorRequiredFieldMissing     = "required field is missing"
	ErrorCircularReference        = "circular reference detected"
	ErrorInvalidTransformation    = "invalid transformation"
	ErrorConfigParsingFailed      = "configuration parsing failed"
	ErrorConfigValidationFailed   = "configuration validation failed"
	ErrorFileAccessFailed         = "file access failed"
)

// Default Values
const (
	DefaultSampleSize          = 1000
	DefaultMaxFieldLength      = 1000000
	DefaultNumericPrecision    = 38
	DefaultNumericScale        = 9
	DefaultTimestampFormat     = "2006-01-02 15:04:05"
	DefaultDateFormat          = "2006-01-02"
	DefaultTimeFormat          = "15:04:05"
	DefaultBatchSize           = 1000
	DefaultValidationTimeoutMs = 30000
)

// Precision and Scale Limits
const (
	BigQueryNumericMaxPrecision = 38
	BigQueryNumericMaxScale     = 9
	PostgresNumericMaxPrecision = 1000
	PostgresNumericMaxScale     = 1000
	MaxStringLength             = 1000000
	MaxBinarySize               = 10485760 // 10MB
)

// CSV Type Constants
const (
	CSVTypeString    = "string"
	CSVTypeInteger   = "integer"
	CSVTypeFloat     = "float"
	CSVTypeBoolean   = "boolean"
	CSVTypeDate      = "date"
	CSVTypeTimestamp = "timestamp"
	CSVTypeText      = "text"
	CSVTypeNumber    = "number"
)

// Kafka Type Constants (Avro Schema Types)
const (
	KafkaTypeString  = "string"
	KafkaTypeInt     = "int"
	KafkaTypeLong    = "long"
	KafkaTypeFloat   = "float"
	KafkaTypeDouble  = "double"
	KafkaTypeBoolean = "boolean"
	KafkaTypeBytes   = "bytes"
	KafkaTypeFixed   = "fixed"
	KafkaTypeEnum    = "enum"
	KafkaTypeArray   = "array"
	KafkaTypeMap     = "map"
	KafkaTypeRecord  = "record"
	KafkaTypeUnion   = "union"
	KafkaTypeNull    = "null"
)

// REST API Type Constants (JSON Schema Types)
const (
	RestAPITypeString  = "string"
	RestAPITypeNumber  = "number"
	RestAPITypeInteger = "integer"
	RestAPITypeBoolean = "boolean"
	RestAPITypeArray   = "array"
	RestAPITypeObject  = "object"
	RestAPITypeNull    = "null"
)

// CSV Format Constants
const (
	CSVDelimiterComma     = ","
	CSVDelimiterSemicolon = ";"
	CSVDelimiterTab       = "\t"
	CSVDelimiterPipe      = "|"
	CSVQuoteChar          = "\""
	CSVEscapeChar         = "\\"
)

// Kafka Schema Registry Constants
const (
	AvroSchemaType     = "AVRO"
	JsonSchemaType     = "JSON"
	ProtobufSchemaType = "PROTOBUF"
)

// REST API Format Constants
const (
	RestAPIFormatJSON = "json"
	RestAPIFormatXML  = "xml"
	RestAPIFormatYAML = "yaml"
	RestAPIFormatText = "text"
)

// Data Format Constants
const (
	DataFormatCSV     = "csv"
	DataFormatJSON    = "json"
	DataFormatAvro    = "avro"
	DataFormatParquet = "parquet"
	DataFormatXML     = "xml"
	DataFormatYAML    = "yaml"
)

// Schema Evolution Constants
const (
	SchemaEvolutionNone     = "none"
	SchemaEvolutionBackward = "backward"
	SchemaEvolutionForward  = "forward"
	SchemaEvolutionFull     = "full"
)

// Serialization Constants
const (
	SerializationJSON     = "json"
	SerializationAvro     = "avro"
	SerializationProtobuf = "protobuf"
	SerializationText     = "text"
	SerializationBinary   = "binary"
)

// Kafka Topic Configuration Constants
const (
	DefaultPartitions        = 1
	DefaultReplicationFactor = 1
	DefaultRetentionMs       = 604800000 // 7 days
	DefaultSegmentMs         = 86400000  // 1 day
)

// REST API Configuration Constants
const (
	DefaultTimeout     = 30000 // 30 seconds
	DefaultRetries     = 3
	DefaultRateLimit   = 1000 // requests per minute
	DefaultPageSize    = 100
	DefaultContentType = "application/json"
	DefaultAcceptType  = "application/json"
)

// CSV Configuration Constants
const (
	DefaultCSVDelimiter  = ","
	DefaultCSVQuote      = "\""
	DefaultCSVEscape     = "\\"
	DefaultCSVComment    = "#"
	DefaultCSVSkipRows   = 0
	DefaultCSVMaxRows    = 1000000
	DefaultCSVBufferSize = 65536 // 64KB
)

// Encoding Constants
const (
	EncodingUTF8   = "utf-8"
	EncodingUTF16  = "utf-16"
	EncodingLatin1 = "latin-1"
	EncodingASCII  = "ascii"
	EncodingBase64 = "base64"
)

// Compression Constants
const (
	CompressionNone   = "none"
	CompressionGzip   = "gzip"
	CompressionSnappy = "snappy"
	CompressionLZ4    = "lz4"
	CompressionZstd   = "zstd"
)

// Additional Error Constants for New Connectors
const (
	ErrorInvalidCSVFormat      = "invalid CSV format"
	ErrorKafkaConnectionFailed = "kafka connection failed"
	ErrorRestAPICallFailed     = "REST API call failed"
	ErrorSchemaRegistryFailed  = "schema registry operation failed"
	ErrorSerializationFailed   = "data serialization failed"
	ErrorDeserializationFailed = "data deserialization failed"
	ErrorTopicNotFound         = "kafka topic not found"
	ErrorEndpointNotFound      = "REST API endpoint not found"
	ErrorInvalidAvroSchema     = "invalid Avro schema"
	ErrorInvalidJSONSchema     = "invalid JSON schema"
	ErrorDataFormatMismatch    = "data format mismatch"
	ErrorEncodingNotSupported  = "encoding not supported"
	ErrorCompressionFailed     = "compression operation failed"
)
