package mapping

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/riandyhasan/gwarp/pkg/types"
)

// DefaultSchemaMapper provides comprehensive schema mapping capabilities
type DefaultSchemaMapper struct {
	typeMapper        TypeMapper
	fieldMapper       FieldMapper
	configLoader      MappingConfigLoader
	supportedMappings []ConnectorPair
}

// NewDefaultSchemaMapper creates a new default schema mapper
//
// Params:
// - typeMapper: type mapping implementation
// - fieldMapper: field mapping implementation
// - configLoader: mapping configuration loader
//
// Return:
// - *DefaultSchemaMapper: configured schema mapper instance
func NewDefaultSchemaMapper(typeMapper TypeMapper, fieldMapper FieldMapper, configLoader MappingConfigLoader) *DefaultSchemaMapper {
	mapper := &DefaultSchemaMapper{
		typeMapper:   typeMapper,
		fieldMapper:  fieldMapper,
		configLoader: configLoader,
	}

	mapper.initializeSupportedMappings()
	return mapper
}

// MapSchema converts a source schema to target connector format
//
// Params:
// - ctx: context for cancellation and timeouts
// - sourceSchema: the source schema to map from
// - targetConnectorType: the target connector type to map to
// - mappingConfig: optional explicit mapping configuration
//
// Return:
// - *types.Schema: the mapped schema for the target connector
// - error: mapping errors or incompatibility issues
func (m *DefaultSchemaMapper) MapSchema(ctx context.Context, sourceSchema *types.Schema, targetConnectorType string, mappingConfig *MappingConfig) (*types.Schema, error) {
	if sourceSchema == nil {
		return nil, errors.New(ErrorInvalidSourceSchema)
	}

	if targetConnectorType == "" {
		return nil, errors.New(ErrorInvalidTargetType)
	}

	// Determine source connector type from schema or mapping config
	sourceConnectorType := m.determineSourceConnectorType(sourceSchema, mappingConfig)

	// Check if mapping is supported
	if !m.isMappingSupported(sourceConnectorType, targetConnectorType) {
		return nil, fmt.Errorf("%s: %s -> %s", ErrorUnsupportedConnectorPair, sourceConnectorType, targetConnectorType)
	}

	// Apply mapping configuration if provided
	effectiveConfig := m.buildEffectiveConfig(sourceConnectorType, targetConnectorType, mappingConfig)

	// Create target schema structure
	targetSchema := &types.Schema{
		TableName:   m.mapTableName(sourceSchema.TableName, effectiveConfig),
		Database:    m.mapDatabaseName(sourceSchema.Database, effectiveConfig),
		Namespace:   m.mapNamespace(sourceSchema.Namespace, effectiveConfig),
		Columns:     make([]*types.Column, 0),
		PrimaryKeys: make([]string, 0),
		Indexes:     make([]*types.Index, 0),
		CreatedAt:   time.Now(),
	}

	// Map columns
	mappedColumns, err := m.mapColumns(ctx, sourceSchema.Columns, sourceConnectorType, targetConnectorType, effectiveConfig)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFieldMappingFailed, err)
	}
	targetSchema.Columns = mappedColumns

	// Map primary keys
	targetSchema.PrimaryKeys = m.mapPrimaryKeys(sourceSchema.PrimaryKeys, mappedColumns, effectiveConfig)

	// Map indexes
	targetSchema.Indexes = m.mapIndexes(sourceSchema.Indexes, mappedColumns, effectiveConfig)

	// Copy metadata
	targetSchema.RowCount = sourceSchema.RowCount
	targetSchema.SizeBytes = sourceSchema.SizeBytes

	return targetSchema, nil
}

// ValidateMapping validates compatibility between source and target schemas
//
// Params:
// - ctx: context for cancellation and timeouts
// - sourceSchema: the source schema
// - targetSchema: the target schema
//
// Return:
// - *ValidationResult: detailed validation results
// - error: validation process errors
func (m *DefaultSchemaMapper) ValidateMapping(ctx context.Context, sourceSchema *types.Schema, targetSchema *types.Schema) (*ValidationResult, error) {
	result := &ValidationResult{
		IsValid:           true,
		Warnings:          make([]ValidationWarning, 0),
		Errors:            make([]ValidationError, 0),
		IncompatibleTypes: make([]IncompatibleTypeInfo, 0),
		DataLossRisks:     make([]DataLossRisk, 0),
	}

	// Validate schema structure
	if err := m.validateSchemaStructure(sourceSchema, targetSchema, result); err != nil {
		return result, err
	}

	// Validate column mappings
	if err := m.validateColumnMappings(sourceSchema.Columns, targetSchema.Columns, result); err != nil {
		return result, err
	}

	// Validate constraints and indexes
	m.validateConstraints(sourceSchema, targetSchema, result)

	// Set overall validity
	result.IsValid = len(result.Errors) == 0

	return result, nil
}

// GetSupportedMappings returns all supported connector pairs
//
// Return:
// - []ConnectorPair: list of supported mapping pairs
func (m *DefaultSchemaMapper) GetSupportedMappings() []ConnectorPair {
	return m.supportedMappings
}

// initializeSupportedMappings sets up the supported connector mapping pairs
func (m *DefaultSchemaMapper) initializeSupportedMappings() {
	m.supportedMappings = []ConnectorPair{
		{Source: ConnectorTypePostgres, Target: ConnectorTypeBigQuery},
		{Source: ConnectorTypeBigQuery, Target: ConnectorTypePostgres},
	}
}

// determineSourceConnectorType identifies the source connector type
//
// Params:
// - sourceSchema: the source schema
// - mappingConfig: optional mapping configuration
//
// Return:
// - string: the determined source connector type
func (m *DefaultSchemaMapper) determineSourceConnectorType(sourceSchema *types.Schema, mappingConfig *MappingConfig) string {
	if mappingConfig != nil && mappingConfig.SourceType != "" {
		return mappingConfig.SourceType
	}

	// Try to infer from column types
	if len(sourceSchema.Columns) > 0 {
		firstColumn := sourceSchema.Columns[0]
		switch firstColumn.DataType {
		case PostgresTypeBigint, PostgresTypeInteger, PostgresTypeText, PostgresTypeBoolean:
			return ConnectorTypePostgres
		case BigQueryTypeInt64, BigQueryTypeString, BigQueryTypeBool, BigQueryTypeFloat64:
			return ConnectorTypeBigQuery
		}
	}

	// Default fallback
	return ConnectorTypePostgres
}

// isMappingSupported checks if mapping between two connectors is supported
//
// Params:
// - sourceType: source connector type
// - targetType: target connector type
//
// Return:
// - bool: true if mapping is supported
func (m *DefaultSchemaMapper) isMappingSupported(sourceType, targetType string) bool {
	for _, pair := range m.supportedMappings {
		if pair.Source == sourceType && pair.Target == targetType {
			return true
		}
	}
	return false
}

// buildEffectiveConfig creates an effective mapping configuration
//
// Params:
// - sourceType: source connector type
// - targetType: target connector type
// - userConfig: user-provided mapping configuration
//
// Return:
// - *MappingConfig: effective configuration with defaults applied
func (m *DefaultSchemaMapper) buildEffectiveConfig(sourceType, targetType string, userConfig *MappingConfig) *MappingConfig {
	config := &MappingConfig{
		Version:    MappingConfigVersion,
		SourceType: sourceType,
		TargetType: targetType,
		Options: &MappingOptions{
			DropIncompatibleFields: false,
			StrictTypeMapping:      false,
			PreservePrecision:      true,
			HandleNulls:            HandleNullsKeep,
			DateTimeFormat:         DefaultTimestampFormat,
		},
		TypeMappings:  make(map[string]string),
		FieldMappings: make([]*FieldMappingRule, 0),
	}

	// Apply user configuration overrides
	if userConfig != nil {
		m.mergeUserConfig(config, userConfig)
	}

	return config
}

// mergeUserConfig merges user configuration into effective configuration
//
// Params:
// - effectiveConfig: the effective configuration to update
// - userConfig: user-provided configuration
func (m *DefaultSchemaMapper) mergeUserConfig(effectiveConfig *MappingConfig, userConfig *MappingConfig) {
	if userConfig.Name != "" {
		effectiveConfig.Name = userConfig.Name
	}
	if userConfig.Description != "" {
		effectiveConfig.Description = userConfig.Description
	}

	// Merge type mappings
	for sourceType, targetType := range userConfig.TypeMappings {
		effectiveConfig.TypeMappings[sourceType] = targetType
	}

	// Merge field mappings
	effectiveConfig.FieldMappings = append(effectiveConfig.FieldMappings, userConfig.FieldMappings...)

	// Merge table mapping
	if userConfig.TableMapping != nil {
		effectiveConfig.TableMapping = userConfig.TableMapping
	}

	// Merge options
	if userConfig.Options != nil {
		m.mergeOptions(effectiveConfig.Options, userConfig.Options)
	}
}

// mergeOptions merges user options into effective options
//
// Params:
// - effectiveOptions: the effective options to update
// - userOptions: user-provided options
func (m *DefaultSchemaMapper) mergeOptions(effectiveOptions *MappingOptions, userOptions *MappingOptions) {
	if userOptions.HandleNulls != "" {
		effectiveOptions.HandleNulls = userOptions.HandleNulls
	}
	if userOptions.DateTimeFormat != "" {
		effectiveOptions.DateTimeFormat = userOptions.DateTimeFormat
	}

	// Boolean options - only apply if explicitly set
	effectiveOptions.DropIncompatibleFields = userOptions.DropIncompatibleFields
	effectiveOptions.StrictTypeMapping = userOptions.StrictTypeMapping
	effectiveOptions.PreservePrecision = userOptions.PreservePrecision
}

// mapTableName maps the table name according to configuration
//
// Params:
// - sourceName: source table name
// - config: mapping configuration
//
// Return:
// - string: mapped table name
func (m *DefaultSchemaMapper) mapTableName(sourceName string, config *MappingConfig) string {
	if config.TableMapping != nil && config.TableMapping.TargetTable != "" {
		return config.TableMapping.TargetTable
	}
	return sourceName
}

// mapDatabaseName maps the database name according to configuration
//
// Params:
// - sourceName: source database name
// - config: mapping configuration
//
// Return:
// - string: mapped database name
func (m *DefaultSchemaMapper) mapDatabaseName(sourceName string, config *MappingConfig) string {
	// Database mapping logic can be extended here
	return sourceName
}

// mapNamespace maps the namespace according to configuration
//
// Params:
// - sourceNamespace: source namespace
// - config: mapping configuration
//
// Return:
// - string: mapped namespace
func (m *DefaultSchemaMapper) mapNamespace(sourceNamespace string, config *MappingConfig) string {
	if config.TableMapping != nil && config.TableMapping.TargetNamespace != "" {
		return config.TableMapping.TargetNamespace
	}
	return sourceNamespace
}

// mapColumns maps all columns from source to target format
//
// Params:
// - ctx: context for cancellation
// - sourceColumns: source column definitions
// - sourceConnectorType: source connector type
// - targetConnectorType: target connector type
// - config: mapping configuration
//
// Return:
// - []*types.Column: mapped columns
// - error: column mapping errors
func (m *DefaultSchemaMapper) mapColumns(ctx context.Context, sourceColumns []*types.Column, sourceConnectorType, targetConnectorType string, config *MappingConfig) ([]*types.Column, error) {
	mappedColumns := make([]*types.Column, 0)

	for _, sourceColumn := range sourceColumns {
		// Check for explicit field mapping
		fieldRules := m.findFieldMappingRules(sourceColumn.Name, config.FieldMappings)

		if len(fieldRules) > 0 {
			// Apply explicit field mapping
			columns, err := m.fieldMapper.MapField(sourceColumn, fieldRules)
			if err != nil {
				return nil, fmt.Errorf("failed to map field %s: %w", sourceColumn.Name, err)
			}
			mappedColumns = append(mappedColumns, columns...)
		} else {
			// Apply automatic type mapping
			mappedColumn, err := m.mapSingleColumn(sourceColumn, sourceConnectorType, targetConnectorType, config)
			if err != nil {
				if config.Options.DropIncompatibleFields {
					continue // Skip incompatible fields
				}
				return nil, fmt.Errorf("failed to map column %s: %w", sourceColumn.Name, err)
			}
			mappedColumns = append(mappedColumns, mappedColumn)
		}
	}

	return mappedColumns, nil
}

// mapSingleColumn maps a single column using automatic type mapping
//
// Params:
// - sourceColumn: source column definition
// - sourceConnectorType: source connector type
// - targetConnectorType: target connector type
// - config: mapping configuration
//
// Return:
// - *types.Column: mapped column
// - error: column mapping errors
func (m *DefaultSchemaMapper) mapSingleColumn(sourceColumn *types.Column, sourceConnectorType, targetConnectorType string, config *MappingConfig) (*types.Column, error) {
	// Check for explicit type mapping
	var targetType string
	var err error

	if explicitType, exists := config.TypeMappings[sourceColumn.DataType]; exists {
		targetType = explicitType
	} else {
		// Use automatic type mapping
		targetType, err = m.typeMapper.MapType(sourceColumn.DataType, sourceConnectorType, targetConnectorType)
		if err != nil {
			return nil, err
		}
	}

	// Create mapped column
	mappedColumn := &types.Column{
		Name:         sourceColumn.Name,
		DataType:     targetType,
		StandardType: sourceColumn.StandardType,
		Nullable:     sourceColumn.Nullable,
		DefaultValue: sourceColumn.DefaultValue,
		MaxLength:    sourceColumn.MaxLength,
		Precision:    sourceColumn.Precision,
		Scale:        sourceColumn.Scale,
		IsPrimaryKey: sourceColumn.IsPrimaryKey,
		IsUnique:     sourceColumn.IsUnique,
		IsIndexed:    sourceColumn.IsIndexed,
		Position:     sourceColumn.Position,
		Description:  sourceColumn.Description,
		Tags:         sourceColumn.Tags,
	}

	return mappedColumn, nil
}

// findFieldMappingRules finds applicable field mapping rules for a column
//
// Params:
// - columnName: name of the column
// - fieldMappings: available field mapping rules
//
// Return:
// - []*FieldMappingRule: applicable mapping rules
func (m *DefaultSchemaMapper) findFieldMappingRules(columnName string, fieldMappings []*FieldMappingRule) []*FieldMappingRule {
	var applicableRules []*FieldMappingRule

	for _, rule := range fieldMappings {
		if rule.SourceField == columnName {
			applicableRules = append(applicableRules, rule)
		}
	}

	return applicableRules
}

// mapPrimaryKeys maps primary key constraints
//
// Params:
// - sourcePrimaryKeys: source primary key column names
// - mappedColumns: mapped column definitions
// - config: mapping configuration
//
// Return:
// - []string: mapped primary key column names
func (m *DefaultSchemaMapper) mapPrimaryKeys(sourcePrimaryKeys []string, mappedColumns []*types.Column, config *MappingConfig) []string {
	mappedKeys := make([]string, 0)

	for _, sourceKey := range sourcePrimaryKeys {
		// Find corresponding mapped column
		for _, column := range mappedColumns {
			if column.Name == sourceKey && column.IsPrimaryKey {
				mappedKeys = append(mappedKeys, column.Name)
				break
			}
		}
	}

	return mappedKeys
}

// mapIndexes maps index definitions
//
// Params:
// - sourceIndexes: source index definitions
// - mappedColumns: mapped column definitions
// - config: mapping configuration
//
// Return:
// - []*types.Index: mapped index definitions
func (m *DefaultSchemaMapper) mapIndexes(sourceIndexes []*types.Index, mappedColumns []*types.Column, config *MappingConfig) []*types.Index {
	mappedIndexes := make([]*types.Index, 0)

	columnMapping := make(map[string]string)
	for _, column := range mappedColumns {
		columnMapping[column.Name] = column.Name
	}

	for _, sourceIndex := range sourceIndexes {
		mappedIndex := &types.Index{
			Name:      sourceIndex.Name,
			Type:      sourceIndex.Type,
			Columns:   make([]string, 0),
			IsUnique:  sourceIndex.IsUnique,
			IsPrimary: sourceIndex.IsPrimary,
			Direction: sourceIndex.Direction,
			Condition: sourceIndex.Condition,
		}

		// Map index columns
		for _, sourceColumn := range sourceIndex.Columns {
			if mappedColumn, exists := columnMapping[sourceColumn]; exists {
				mappedIndex.Columns = append(mappedIndex.Columns, mappedColumn)
			}
		}

		// Only include index if it has valid columns
		if len(mappedIndex.Columns) > 0 {
			mappedIndexes = append(mappedIndexes, mappedIndex)
		}
	}

	return mappedIndexes
}

// validateSchemaStructure validates basic schema structure compatibility
//
// Params:
// - sourceSchema: source schema
// - targetSchema: target schema
// - result: validation result to update
//
// Return:
// - error: validation process errors
func (m *DefaultSchemaMapper) validateSchemaStructure(sourceSchema *types.Schema, targetSchema *types.Schema, result *ValidationResult) error {
	if sourceSchema.TableName == "" {
		result.Errors = append(result.Errors, ValidationError{
			Field:   "table_name",
			Message: "Source table name is required",
			Code:    "MISSING_TABLE_NAME",
		})
	}

	if len(sourceSchema.Columns) == 0 {
		result.Errors = append(result.Errors, ValidationError{
			Field:   "columns",
			Message: "Source schema must have at least one column",
			Code:    "NO_COLUMNS",
		})
	}

	return nil
}

// validateColumnMappings validates individual column mappings
//
// Params:
// - sourceColumns: source column definitions
// - targetColumns: target column definitions
// - result: validation result to update
//
// Return:
// - error: validation process errors
func (m *DefaultSchemaMapper) validateColumnMappings(sourceColumns []*types.Column, targetColumns []*types.Column, result *ValidationResult) error {
	sourceColumnMap := make(map[string]*types.Column)
	for _, col := range sourceColumns {
		sourceColumnMap[col.Name] = col
	}

	for _, targetColumn := range targetColumns {
		if sourceColumn, exists := sourceColumnMap[targetColumn.Name]; exists {
			// Validate type compatibility
			if !m.typeMapper.IsCompatible(sourceColumn.DataType, ConnectorTypePostgres, ConnectorTypeBigQuery) {
				result.IncompatibleTypes = append(result.IncompatibleTypes, IncompatibleTypeInfo{
					SourceField: sourceColumn.Name,
					SourceType:  sourceColumn.DataType,
					TargetType:  targetColumn.DataType,
					Reason:      "Type mapping not supported",
				})
			}
		}
	}

	return nil
}

// validateConstraints validates constraint mappings
//
// Params:
// - sourceSchema: source schema
// - targetSchema: target schema
// - result: validation result to update
func (m *DefaultSchemaMapper) validateConstraints(sourceSchema *types.Schema, targetSchema *types.Schema, result *ValidationResult) {
	// Check for primary key preservation
	if len(sourceSchema.PrimaryKeys) > 0 && len(targetSchema.PrimaryKeys) == 0 {
		result.Warnings = append(result.Warnings, ValidationWarning{
			Field:      "primary_keys",
			Message:    "Primary key constraints may not be preserved in target schema",
			Severity:   SeverityWarning,
			Suggestion: "Verify primary key mapping configuration",
		})
	}

	// Check for index preservation
	if len(sourceSchema.Indexes) > len(targetSchema.Indexes) {
		result.Warnings = append(result.Warnings, ValidationWarning{
			Field:      "indexes",
			Message:    "Some indexes may not be preserved in target schema",
			Severity:   SeverityWarning,
			Suggestion: "Review index mapping requirements",
		})
	}
}
