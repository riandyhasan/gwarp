package mapping

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/riandyhasan/gwarp/internal/utils"
	"gopkg.in/yaml.v3"
)

// YAMLMappingConfigLoader loads and manages YAML mapping configuration files
type YAMLMappingConfigLoader struct {
	baseDirectory string
}

// NewYAMLMappingConfigLoader creates a new YAML mapping configuration loader
//
// Params:
// - baseDirectory: base directory for mapping configuration files
//
// Return:
// - *YAMLMappingConfigLoader: configured loader instance
func NewYAMLMappingConfigLoader(baseDirectory string) *YAMLMappingConfigLoader {
	if baseDirectory == "" {
		baseDirectory = DefaultMappingDir
	}

	return &YAMLMappingConfigLoader{
		baseDirectory: baseDirectory,
	}
}

// LoadConfig loads mapping configuration from a YAML file
//
// Params:
// - configPath: path to the mapping configuration file
//
// Return:
// - *MappingConfig: loaded mapping configuration
// - error: loading or parsing errors
func (l *YAMLMappingConfigLoader) LoadConfig(configPath string) (*MappingConfig, error) {
	if utils.IsEmpty(configPath) {
		return nil, fmt.Errorf("%s: config path cannot be empty", ErrorConfigParsingFailed)
	}

	// Resolve full path
	fullPath := l.resolveConfigPath(configPath)

	// Check if file exists
	if _, err := os.Stat(fullPath); os.IsNotExist(err) {
		return nil, fmt.Errorf("%s: file does not exist: %s", ErrorMappingConfigNotFound, fullPath)
	}

	// Read file content
	data, err := os.ReadFile(fullPath)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFileAccessFailed, err)
	}

	// Parse YAML
	var config MappingConfig
	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorConfigParsingFailed, err)
	}

	// Set timestamps if not provided
	if config.CreatedAt.IsZero() {
		config.CreatedAt = time.Now()
	}
	config.UpdatedAt = time.Now()

	// Validate configuration
	if err := l.ValidateConfig(&config); err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorConfigValidationFailed, err)
	}

	return &config, nil
}

// SaveConfig saves mapping configuration to a YAML file
//
// Params:
// - config: mapping configuration to save
// - configPath: path to save the configuration file
//
// Return:
// - error: saving or serialization errors
func (l *YAMLMappingConfigLoader) SaveConfig(config *MappingConfig, configPath string) error {
	if config == nil {
		return fmt.Errorf("mapping config cannot be nil")
	}

	if utils.IsEmpty(configPath) {
		return fmt.Errorf("config path cannot be empty")
	}

	// Validate configuration before saving
	if err := l.ValidateConfig(config); err != nil {
		return fmt.Errorf("%s: %w", ErrorConfigValidationFailed, err)
	}

	// Resolve full path
	fullPath := l.resolveConfigPath(configPath)

	// Ensure directory exists
	if err := l.ensureDirectory(filepath.Dir(fullPath)); err != nil {
		return fmt.Errorf("failed to create directory: %w", err)
	}

	// Set update timestamp
	config.UpdatedAt = time.Now()
	if config.CreatedAt.IsZero() {
		config.CreatedAt = time.Now()
	}

	// Marshal to YAML
	data, err := yaml.Marshal(config)
	if err != nil {
		return fmt.Errorf("failed to marshal config to YAML: %w", err)
	}

	// Write to file
	if err := os.WriteFile(fullPath, data, 0644); err != nil {
		return fmt.Errorf("%s: %w", ErrorFileAccessFailed, err)
	}

	return nil
}

// ValidateConfig validates a mapping configuration
//
// Params:
// - config: mapping configuration to validate
//
// Return:
// - error: validation errors
func (l *YAMLMappingConfigLoader) ValidateConfig(config *MappingConfig) error {
	if config == nil {
		return fmt.Errorf("mapping config cannot be nil")
	}

	// Validate required fields
	if utils.IsEmpty(config.Version) {
		return fmt.Errorf("version is required")
	}

	if utils.IsEmpty(config.SourceType) {
		return fmt.Errorf("source_type is required")
	}

	if utils.IsEmpty(config.TargetType) {
		return fmt.Errorf("target_type is required")
	}

	// Validate supported connector types
	if err := l.validateConnectorType(config.SourceType, "source_type"); err != nil {
		return err
	}

	if err := l.validateConnectorType(config.TargetType, "target_type"); err != nil {
		return err
	}

	// Validate field mappings
	if err := l.validateFieldMappings(config.FieldMappings); err != nil {
		return fmt.Errorf("invalid field mappings: %w", err)
	}

	// Validate table mapping
	if err := l.validateTableMapping(config.TableMapping); err != nil {
		return fmt.Errorf("invalid table mapping: %w", err)
	}

	// Validate options
	if err := l.validateOptions(config.Options); err != nil {
		return fmt.Errorf("invalid options: %w", err)
	}

	return nil
}

// resolveConfigPath resolves the full path to a configuration file
//
// Params:
// - configPath: input configuration path
//
// Return:
// - string: resolved full path
func (l *YAMLMappingConfigLoader) resolveConfigPath(configPath string) string {
	// If absolute path, use as-is
	if filepath.IsAbs(configPath) {
		return configPath
	}

	// If relative path, resolve against base directory
	fullPath := filepath.Join(l.baseDirectory, configPath)

	// Add extension if not present
	if filepath.Ext(fullPath) == "" {
		fullPath += MappingFileExtension
	}

	return fullPath
}

// ensureDirectory creates directory if it doesn't exist
//
// Params:
// - dirPath: directory path to create
//
// Return:
// - error: directory creation errors
func (l *YAMLMappingConfigLoader) ensureDirectory(dirPath string) error {
	if _, err := os.Stat(dirPath); os.IsNotExist(err) {
		if err := os.MkdirAll(dirPath, 0755); err != nil {
			return err
		}
	}
	return nil
}

// validateConnectorType validates a connector type
//
// Params:
// - connectorType: connector type to validate
// - fieldName: field name for error reporting
//
// Return:
// - error: validation errors
func (l *YAMLMappingConfigLoader) validateConnectorType(connectorType, fieldName string) error {
	supportedTypes := []string{
		ConnectorTypePostgres,
		ConnectorTypeBigQuery,
		ConnectorTypeCSV,
		ConnectorTypeKafka,
		ConnectorTypeRestAPI,
	}

	for _, supportedType := range supportedTypes {
		if connectorType == supportedType {
			return nil
		}
	}

	return fmt.Errorf("unsupported connector type '%s' for %s", connectorType, fieldName)
}

// validateFieldMappings validates field mapping rules
//
// Params:
// - fieldMappings: field mapping rules to validate
//
// Return:
// - error: validation errors
func (l *YAMLMappingConfigLoader) validateFieldMappings(fieldMappings []*FieldMappingRule) error {
	if len(fieldMappings) == 0 {
		return nil // Field mappings are optional
	}

	sourceFieldMap := make(map[string]bool)

	for i, mapping := range fieldMappings {
		if mapping == nil {
			return fmt.Errorf("field mapping at index %d is nil", i)
		}

		// Validate required fields
		if utils.IsEmpty(mapping.SourceField) {
			return fmt.Errorf("field mapping at index %d: source_field is required", i)
		}

		if len(mapping.TargetFields) == 0 {
			return fmt.Errorf("field mapping at index %d: at least one target_field is required", i)
		}

		// Check for duplicate source fields
		if sourceFieldMap[mapping.SourceField] {
			return fmt.Errorf("duplicate source field '%s' in field mappings", mapping.SourceField)
		}
		sourceFieldMap[mapping.SourceField] = true

		// Validate target fields
		targetFieldMap := make(map[string]bool)
		for j, targetField := range mapping.TargetFields {
			if utils.IsEmpty(targetField) {
				return fmt.Errorf("field mapping at index %d: target_field at index %d cannot be empty", i, j)
			}

			if targetFieldMap[targetField] {
				return fmt.Errorf("duplicate target field '%s' in mapping for source field '%s'", targetField, mapping.SourceField)
			}
			targetFieldMap[targetField] = true
		}

		// Validate transformation
		if err := l.validateTransformation(mapping.Transform); err != nil {
			return fmt.Errorf("field mapping at index %d: %w", i, err)
		}
	}

	return nil
}

// validateTableMapping validates table mapping rule
//
// Params:
// - tableMapping: table mapping rule to validate
//
// Return:
// - error: validation errors
func (l *YAMLMappingConfigLoader) validateTableMapping(tableMapping *TableMappingRule) error {
	if tableMapping == nil {
		return nil // Table mapping is optional
	}

	// Source table is required if table mapping is provided
	if utils.IsEmpty(tableMapping.SourceTable) {
		return fmt.Errorf("source_table is required when table mapping is specified")
	}

	// Target table is required if table mapping is provided
	if utils.IsEmpty(tableMapping.TargetTable) {
		return fmt.Errorf("target_table is required when table mapping is specified")
	}

	return nil
}

// validateOptions validates mapping options
//
// Params:
// - options: mapping options to validate
//
// Return:
// - error: validation errors
func (l *YAMLMappingConfigLoader) validateOptions(options *MappingOptions) error {
	if options == nil {
		return nil // Options are optional
	}

	// Validate handle_nulls option
	if options.HandleNulls != "" {
		validHandleNulls := []string{
			HandleNullsKeep,
			HandleNullsReplace,
			HandleNullsDrop,
			HandleNullsError,
		}

		valid := false
		for _, validOption := range validHandleNulls {
			if options.HandleNulls == validOption {
				valid = true
				break
			}
		}

		if !valid {
			return fmt.Errorf("invalid handle_nulls option '%s'", options.HandleNulls)
		}
	}

	// Validate datetime format if provided
	if options.DateTimeFormat != "" {
		// Try to parse the format with a sample time
		sampleTime := time.Date(2006, 1, 2, 15, 4, 5, 0, time.UTC)
		formatted := sampleTime.Format(options.DateTimeFormat)

		// Try to parse it back
		if _, err := time.Parse(options.DateTimeFormat, formatted); err != nil {
			return fmt.Errorf("invalid datetime_format '%s': %w", options.DateTimeFormat, err)
		}
	}

	return nil
}

// validateTransformation validates a transformation type
//
// Params:
// - transform: transformation to validate
//
// Return:
// - error: validation errors
func (l *YAMLMappingConfigLoader) validateTransformation(transform string) error {
	if transform == "" || transform == TransformNone {
		return nil
	}

	validTransforms := []string{
		TransformUpperCase,
		TransformLowerCase,
		TransformTrim,
		TransformConcat,
		TransformSplit,
		TransformDefault,
		TransformCustom,
	}

	for _, validTransform := range validTransforms {
		if transform == validTransform {
			return nil
		}
	}

	return fmt.Errorf("invalid transformation '%s'", transform)
}

// GenerateDefaultConfig generates a default mapping configuration for a connector pair
//
// Params:
// - sourceType: source connector type
// - targetType: target connector type
// - name: configuration name
//
// Return:
// - *MappingConfig: generated default configuration
// - error: generation errors
func (l *YAMLMappingConfigLoader) GenerateDefaultConfig(sourceType, targetType, name string) (*MappingConfig, error) {
	if utils.IsEmpty(sourceType) || utils.IsEmpty(targetType) {
		return nil, fmt.Errorf("source and target types are required")
	}

	config := &MappingConfig{
		Version:     MappingConfigVersion,
		Name:        name,
		Description: fmt.Sprintf("Default mapping configuration for %s to %s", sourceType, targetType),
		SourceType:  sourceType,
		TargetType:  targetType,
		Options: &MappingOptions{
			DropIncompatibleFields: false,
			StrictTypeMapping:      false,
			PreservePrecision:      true,
			HandleNulls:            HandleNullsKeep,
			DateTimeFormat:         DefaultTimestampFormat,
		},
		TypeMappings:  make(map[string]string),
		FieldMappings: make([]*FieldMappingRule, 0),
		CreatedAt:     time.Now(),
		UpdatedAt:     time.Now(),
	}

	// Add connector-specific default type mappings
	config.TypeMappings = l.generateDefaultTypeMappings(sourceType, targetType)

	return config, nil
}

// generateDefaultTypeMappings generates default type mappings for a connector pair
//
// Params:
// - sourceType: source connector type
// - targetType: target connector type
//
// Return:
// - map[string]string: default type mappings
func (l *YAMLMappingConfigLoader) generateDefaultTypeMappings(sourceType, targetType string) map[string]string {
	var mappings map[string]string

	switch sourceType + "->" + targetType {
	// PostgreSQL -> BigQuery
	case ConnectorTypePostgres + "->" + ConnectorTypeBigQuery:
		mappings = map[string]string{
			PostgresTypeBigint:          BigQueryTypeInt64,
			PostgresTypeInteger:         BigQueryTypeInt64,
			PostgresTypeSmallint:        BigQueryTypeInt64,
			PostgresTypeText:            BigQueryTypeString,
			PostgresTypeVarchar:         BigQueryTypeString,
			PostgresTypeBoolean:         BigQueryTypeBool,
			PostgresTypeDate:            BigQueryTypeDate,
			PostgresTypeTimestamp:       BigQueryTypeTimestamp,
			PostgresTypeNumeric:         BigQueryTypeNumeric,
			PostgresTypeReal:            BigQueryTypeFloat64,
			PostgresTypeDoublePrecision: BigQueryTypeFloat64,
			PostgresTypeJsonb:           BigQueryTypeJSON,
		}

	// BigQuery -> PostgreSQL
	case ConnectorTypeBigQuery + "->" + ConnectorTypePostgres:
		mappings = map[string]string{
			BigQueryTypeInt64:     PostgresTypeBigint,
			BigQueryTypeFloat64:   PostgresTypeDoublePrecision,
			BigQueryTypeString:    PostgresTypeText,
			BigQueryTypeBool:      PostgresTypeBoolean,
			BigQueryTypeDate:      PostgresTypeDate,
			BigQueryTypeTimestamp: PostgresTypeTimestamptz,
			BigQueryTypeNumeric:   PostgresTypeNumeric,
			BigQueryTypeJSON:      PostgresTypeJsonb,
		}

	// PostgreSQL -> CSV
	case ConnectorTypePostgres + "->" + ConnectorTypeCSV:
		mappings = map[string]string{
			PostgresTypeBigint:          CSVTypeInteger,
			PostgresTypeInteger:         CSVTypeInteger,
			PostgresTypeSmallint:        CSVTypeInteger,
			PostgresTypeText:            CSVTypeString,
			PostgresTypeVarchar:         CSVTypeString,
			PostgresTypeBoolean:         CSVTypeBoolean,
			PostgresTypeDate:            CSVTypeDate,
			PostgresTypeTimestamp:       CSVTypeTimestamp,
			PostgresTypeNumeric:         CSVTypeNumber,
			PostgresTypeReal:            CSVTypeFloat,
			PostgresTypeDoublePrecision: CSVTypeFloat,
		}

	// CSV -> PostgreSQL
	case ConnectorTypeCSV + "->" + ConnectorTypePostgres:
		mappings = map[string]string{
			CSVTypeInteger:   PostgresTypeBigint,
			CSVTypeFloat:     PostgresTypeDoublePrecision,
			CSVTypeNumber:    PostgresTypeNumeric,
			CSVTypeString:    PostgresTypeText,
			CSVTypeText:      PostgresTypeText,
			CSVTypeBoolean:   PostgresTypeBoolean,
			CSVTypeDate:      PostgresTypeDate,
			CSVTypeTimestamp: PostgresTypeTimestamp,
		}

	// BigQuery -> CSV
	case ConnectorTypeBigQuery + "->" + ConnectorTypeCSV:
		mappings = map[string]string{
			BigQueryTypeInt64:     CSVTypeInteger,
			BigQueryTypeFloat64:   CSVTypeFloat,
			BigQueryTypeString:    CSVTypeString,
			BigQueryTypeBool:      CSVTypeBoolean,
			BigQueryTypeDate:      CSVTypeDate,
			BigQueryTypeTimestamp: CSVTypeTimestamp,
			BigQueryTypeNumeric:   CSVTypeNumber,
		}

	// CSV -> BigQuery
	case ConnectorTypeCSV + "->" + ConnectorTypeBigQuery:
		mappings = map[string]string{
			CSVTypeInteger:   BigQueryTypeInt64,
			CSVTypeFloat:     BigQueryTypeFloat64,
			CSVTypeNumber:    BigQueryTypeNumeric,
			CSVTypeString:    BigQueryTypeString,
			CSVTypeText:      BigQueryTypeString,
			CSVTypeBoolean:   BigQueryTypeBool,
			CSVTypeDate:      BigQueryTypeDate,
			CSVTypeTimestamp: BigQueryTypeTimestamp,
		}

	// PostgreSQL -> Kafka
	case ConnectorTypePostgres + "->" + ConnectorTypeKafka:
		mappings = map[string]string{
			PostgresTypeBigint:          KafkaTypeLong,
			PostgresTypeInteger:         KafkaTypeInt,
			PostgresTypeSmallint:        KafkaTypeInt,
			PostgresTypeText:            KafkaTypeString,
			PostgresTypeVarchar:         KafkaTypeString,
			PostgresTypeBoolean:         KafkaTypeBoolean,
			PostgresTypeDate:            KafkaTypeString,
			PostgresTypeTimestamp:       KafkaTypeString,
			PostgresTypeNumeric:         KafkaTypeDouble,
			PostgresTypeReal:            KafkaTypeFloat,
			PostgresTypeDoublePrecision: KafkaTypeDouble,
		}

	// Kafka -> PostgreSQL
	case ConnectorTypeKafka + "->" + ConnectorTypePostgres:
		mappings = map[string]string{
			KafkaTypeString:  PostgresTypeText,
			KafkaTypeInt:     PostgresTypeInteger,
			KafkaTypeLong:    PostgresTypeBigint,
			KafkaTypeFloat:   PostgresTypeReal,
			KafkaTypeDouble:  PostgresTypeDoublePrecision,
			KafkaTypeBoolean: PostgresTypeBoolean,
			KafkaTypeBytes:   PostgresTypeBytea,
		}

	// BigQuery -> Kafka
	case ConnectorTypeBigQuery + "->" + ConnectorTypeKafka:
		mappings = map[string]string{
			BigQueryTypeInt64:     KafkaTypeLong,
			BigQueryTypeFloat64:   KafkaTypeDouble,
			BigQueryTypeString:    KafkaTypeString,
			BigQueryTypeBool:      KafkaTypeBoolean,
			BigQueryTypeDate:      KafkaTypeString,
			BigQueryTypeTimestamp: KafkaTypeString,
			BigQueryTypeNumeric:   KafkaTypeDouble,
		}

	// Kafka -> BigQuery
	case ConnectorTypeKafka + "->" + ConnectorTypeBigQuery:
		mappings = map[string]string{
			KafkaTypeString:  BigQueryTypeString,
			KafkaTypeInt:     BigQueryTypeInt64,
			KafkaTypeLong:    BigQueryTypeInt64,
			KafkaTypeFloat:   BigQueryTypeFloat64,
			KafkaTypeDouble:  BigQueryTypeFloat64,
			KafkaTypeBoolean: BigQueryTypeBool,
			KafkaTypeBytes:   BigQueryTypeBytes,
		}

	// CSV -> Kafka
	case ConnectorTypeCSV + "->" + ConnectorTypeKafka:
		mappings = map[string]string{
			CSVTypeInteger:   KafkaTypeLong,
			CSVTypeFloat:     KafkaTypeDouble,
			CSVTypeNumber:    KafkaTypeDouble,
			CSVTypeString:    KafkaTypeString,
			CSVTypeText:      KafkaTypeString,
			CSVTypeBoolean:   KafkaTypeBoolean,
			CSVTypeDate:      KafkaTypeString,
			CSVTypeTimestamp: KafkaTypeString,
		}

	// Kafka -> CSV
	case ConnectorTypeKafka + "->" + ConnectorTypeCSV:
		mappings = map[string]string{
			KafkaTypeString:  CSVTypeString,
			KafkaTypeInt:     CSVTypeInteger,
			KafkaTypeLong:    CSVTypeInteger,
			KafkaTypeFloat:   CSVTypeFloat,
			KafkaTypeDouble:  CSVTypeFloat,
			KafkaTypeBoolean: CSVTypeBoolean,
			KafkaTypeBytes:   CSVTypeString,
		}

	// PostgreSQL -> REST API
	case ConnectorTypePostgres + "->" + ConnectorTypeRestAPI:
		mappings = map[string]string{
			PostgresTypeBigint:          RestAPITypeInteger,
			PostgresTypeInteger:         RestAPITypeInteger,
			PostgresTypeSmallint:        RestAPITypeInteger,
			PostgresTypeText:            RestAPITypeString,
			PostgresTypeVarchar:         RestAPITypeString,
			PostgresTypeBoolean:         RestAPITypeBoolean,
			PostgresTypeDate:            RestAPITypeString,
			PostgresTypeTimestamp:       RestAPITypeString,
			PostgresTypeNumeric:         RestAPITypeNumber,
			PostgresTypeReal:            RestAPITypeNumber,
			PostgresTypeDoublePrecision: RestAPITypeNumber,
			PostgresTypeJsonb:           RestAPITypeObject,
		}

	// REST API -> PostgreSQL
	case ConnectorTypeRestAPI + "->" + ConnectorTypePostgres:
		mappings = map[string]string{
			RestAPITypeString:  PostgresTypeText,
			RestAPITypeNumber:  PostgresTypeNumeric,
			RestAPITypeInteger: PostgresTypeBigint,
			RestAPITypeBoolean: PostgresTypeBoolean,
			RestAPITypeArray:   PostgresTypeJson,
			RestAPITypeObject:  PostgresTypeJsonb,
		}

	// BigQuery -> REST API
	case ConnectorTypeBigQuery + "->" + ConnectorTypeRestAPI:
		mappings = map[string]string{
			BigQueryTypeInt64:     RestAPITypeInteger,
			BigQueryTypeFloat64:   RestAPITypeNumber,
			BigQueryTypeString:    RestAPITypeString,
			BigQueryTypeBool:      RestAPITypeBoolean,
			BigQueryTypeDate:      RestAPITypeString,
			BigQueryTypeTimestamp: RestAPITypeString,
			BigQueryTypeNumeric:   RestAPITypeNumber,
			BigQueryTypeJSON:      RestAPITypeObject,
		}

	// REST API -> BigQuery
	case ConnectorTypeRestAPI + "->" + ConnectorTypeBigQuery:
		mappings = map[string]string{
			RestAPITypeString:  BigQueryTypeString,
			RestAPITypeNumber:  BigQueryTypeFloat64,
			RestAPITypeInteger: BigQueryTypeInt64,
			RestAPITypeBoolean: BigQueryTypeBool,
			RestAPITypeArray:   BigQueryTypeArray,
			RestAPITypeObject:  BigQueryTypeStruct,
		}

	// CSV -> REST API
	case ConnectorTypeCSV + "->" + ConnectorTypeRestAPI:
		mappings = map[string]string{
			CSVTypeInteger:   RestAPITypeInteger,
			CSVTypeFloat:     RestAPITypeNumber,
			CSVTypeNumber:    RestAPITypeNumber,
			CSVTypeString:    RestAPITypeString,
			CSVTypeText:      RestAPITypeString,
			CSVTypeBoolean:   RestAPITypeBoolean,
			CSVTypeDate:      RestAPITypeString,
			CSVTypeTimestamp: RestAPITypeString,
		}

	// REST API -> CSV
	case ConnectorTypeRestAPI + "->" + ConnectorTypeCSV:
		mappings = map[string]string{
			RestAPITypeString:  CSVTypeString,
			RestAPITypeNumber:  CSVTypeFloat,
			RestAPITypeInteger: CSVTypeInteger,
			RestAPITypeBoolean: CSVTypeBoolean,
			RestAPITypeArray:   CSVTypeText,
			RestAPITypeObject:  CSVTypeText,
		}

	// Kafka -> REST API
	case ConnectorTypeKafka + "->" + ConnectorTypeRestAPI:
		mappings = map[string]string{
			KafkaTypeString:  RestAPITypeString,
			KafkaTypeInt:     RestAPITypeInteger,
			KafkaTypeLong:    RestAPITypeInteger,
			KafkaTypeFloat:   RestAPITypeNumber,
			KafkaTypeDouble:  RestAPITypeNumber,
			KafkaTypeBoolean: RestAPITypeBoolean,
			KafkaTypeBytes:   RestAPITypeString,
			KafkaTypeArray:   RestAPITypeArray,
			KafkaTypeRecord:  RestAPITypeObject,
		}

	// REST API -> Kafka
	case ConnectorTypeRestAPI + "->" + ConnectorTypeKafka:
		mappings = map[string]string{
			RestAPITypeString:  KafkaTypeString,
			RestAPITypeNumber:  KafkaTypeDouble,
			RestAPITypeInteger: KafkaTypeLong,
			RestAPITypeBoolean: KafkaTypeBoolean,
			RestAPITypeArray:   KafkaTypeArray,
			RestAPITypeObject:  KafkaTypeRecord,
		}

	default:
		// Return empty mappings for unsupported pairs
		mappings = make(map[string]string)
	}

	return mappings
}
