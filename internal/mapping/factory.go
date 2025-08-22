package mapping

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/riandyhasan/gwarp/pkg/types"
)

// MappingFactory creates and configures schema mapping components
type MappingFactory struct {
	baseDirectory string
}

// NewMappingFactory creates a new mapping factory
//
// Params:
// - baseDirectory: base directory for mapping configuration files
//
// Return:
// - *MappingFactory: configured factory instance
func NewMappingFactory(baseDirectory string) *MappingFactory {
	if baseDirectory == "" {
		baseDirectory = DefaultMappingDir
	}

	return &MappingFactory{
		baseDirectory: baseDirectory,
	}
}

// CreateSchemaMapper creates a fully configured schema mapper
//
// Return:
// - SchemaMapper: configured schema mapper instance
// - error: creation errors
func (f *MappingFactory) CreateSchemaMapper() (SchemaMapper, error) {
	// Create type mapper
	typeMapper := NewMultiConnectorTypeMapper()

	// Create field mapper
	fieldMapper := NewDefaultFieldMapper()

	// Create config loader
	configLoader := NewYAMLMappingConfigLoader(f.baseDirectory)

	// Create schema mapper
	schemaMapper := NewDefaultSchemaMapper(typeMapper, fieldMapper, configLoader)

	return schemaMapper, nil
}

// CreateTypeMapper creates a type mapper for specific connector pairs
//
// Params:
// - sourceType: source connector type
// - targetType: target connector type
//
// Return:
// - TypeMapper: configured type mapper instance
// - error: creation errors
func (f *MappingFactory) CreateTypeMapper(sourceType, targetType string) (TypeMapper, error) {
	// Create multi-connector mapper that supports all combinations
	typeMapper := NewMultiConnectorTypeMapper()

	// Validate that the connector pair is supported
	if !f.isConnectorPairSupported(sourceType, targetType) {
		return nil, fmt.Errorf("%s: %s -> %s", ErrorUnsupportedConnectorPair, sourceType, targetType)
	}

	return typeMapper, nil
}

// CreateFieldMapper creates a field mapper
//
// Return:
// - FieldMapper: configured field mapper instance
func (f *MappingFactory) CreateFieldMapper() FieldMapper {
	return NewDefaultFieldMapper()
}

// CreateConfigLoader creates a mapping configuration loader
//
// Return:
// - MappingConfigLoader: configured config loader instance
func (f *MappingFactory) CreateConfigLoader() MappingConfigLoader {
	return NewYAMLMappingConfigLoader(f.baseDirectory)
}

// MapSchemaWithConfig performs schema mapping using a configuration file
//
// Params:
// - ctx: context for cancellation and timeouts
// - sourceSchema: the source schema to map
// - targetConnectorType: the target connector type
// - configPath: path to the mapping configuration file
//
// Return:
// - *SchemaConversionResult: complete conversion result with validation
// - error: mapping or configuration errors
func (f *MappingFactory) MapSchemaWithConfig(ctx context.Context, sourceSchema interface{}, targetConnectorType string, configPath string) (*SchemaConversionResult, error) {
	// Create schema mapper
	schemaMapper, err := f.CreateSchemaMapper()
	if err != nil {
		return nil, fmt.Errorf("failed to create schema mapper: %w", err)
	}

	// Load mapping configuration
	configLoader := f.CreateConfigLoader()
	mappingConfig, err := configLoader.LoadConfig(configPath)
	if err != nil {
		return nil, fmt.Errorf("failed to load mapping config: %w", err)
	}

	// Convert sourceSchema to proper type (this would depend on your schema type)
	// For now, assuming it's already a *types.Schema
	sourceSchemaTyped, ok := sourceSchema.(*types.Schema)
	if !ok {
		return nil, fmt.Errorf("invalid source schema type")
	}

	// Perform schema mapping
	mappedSchema, err := schemaMapper.MapSchema(ctx, sourceSchemaTyped, targetConnectorType, mappingConfig)
	if err != nil {
		return nil, fmt.Errorf("schema mapping failed: %w", err)
	}

	// Validate mapping
	validationResult, err := schemaMapper.ValidateMapping(ctx, sourceSchemaTyped, mappedSchema)
	if err != nil {
		return nil, fmt.Errorf("mapping validation failed: %w", err)
	}

	// Create conversion result
	result := &SchemaConversionResult{
		MappedSchema:     mappedSchema,
		ValidationResult: validationResult,
		AppliedRules:     f.buildAppliedRules(mappingConfig),
		Warnings:         f.extractWarnings(validationResult),
	}

	return result, nil
}

// MapSchemaAutomatic performs automatic schema mapping without configuration
//
// Params:
// - ctx: context for cancellation and timeouts
// - sourceSchema: the source schema to map
// - sourceConnectorType: the source connector type
// - targetConnectorType: the target connector type
//
// Return:
// - *SchemaConversionResult: complete conversion result with validation
// - error: mapping errors
func (f *MappingFactory) MapSchemaAutomatic(ctx context.Context, sourceSchema interface{}, sourceConnectorType, targetConnectorType string) (*SchemaConversionResult, error) {
	// Create schema mapper
	schemaMapper, err := f.CreateSchemaMapper()
	if err != nil {
		return nil, fmt.Errorf("failed to create schema mapper: %w", err)
	}

	// Convert sourceSchema to proper type
	sourceSchemaTyped, ok := sourceSchema.(*types.Schema)
	if !ok {
		return nil, fmt.Errorf("invalid source schema type")
	}

	// Generate default configuration
	configLoader := f.CreateConfigLoader()
	yamlLoader, ok := configLoader.(*YAMLMappingConfigLoader)
	if !ok {
		return nil, fmt.Errorf("invalid config loader type")
	}

	defaultConfig, err := yamlLoader.GenerateDefaultConfig(sourceConnectorType, targetConnectorType, "automatic")
	if err != nil {
		return nil, fmt.Errorf("failed to generate default config: %w", err)
	}

	// Perform schema mapping
	mappedSchema, err := schemaMapper.MapSchema(ctx, sourceSchemaTyped, targetConnectorType, defaultConfig)
	if err != nil {
		return nil, fmt.Errorf("schema mapping failed: %w", err)
	}

	// Validate mapping
	validationResult, err := schemaMapper.ValidateMapping(ctx, sourceSchemaTyped, mappedSchema)
	if err != nil {
		return nil, fmt.Errorf("mapping validation failed: %w", err)
	}

	// Create conversion result
	result := &SchemaConversionResult{
		MappedSchema:     mappedSchema,
		ValidationResult: validationResult,
		AppliedRules:     f.buildAppliedRules(defaultConfig),
		Warnings:         f.extractWarnings(validationResult),
	}

	return result, nil
}

// GenerateMapping creates a mapping configuration file for a connector pair
//
// Params:
// - sourceType: source connector type
// - targetType: target connector type
// - name: configuration name
// - outputPath: path to save the configuration file
//
// Return:
// - error: generation or saving errors
func (f *MappingFactory) GenerateMapping(sourceType, targetType, name, outputPath string) error {
	// Create config loader
	configLoader := f.CreateConfigLoader()
	yamlLoader, ok := configLoader.(*YAMLMappingConfigLoader)
	if !ok {
		return fmt.Errorf("invalid config loader type")
	}

	// Generate default configuration
	config, err := yamlLoader.GenerateDefaultConfig(sourceType, targetType, name)
	if err != nil {
		return fmt.Errorf("failed to generate default config: %w", err)
	}

	// Resolve output path
	if outputPath == "" {
		outputPath = fmt.Sprintf("%s-to-%s", sourceType, targetType)
	}

	// Save configuration
	if err := configLoader.SaveConfig(config, outputPath); err != nil {
		return fmt.Errorf("failed to save config: %w", err)
	}

	return nil
}

// ValidateMapping validates a mapping configuration file
//
// Params:
// - configPath: path to the mapping configuration file
//
// Return:
// - *ValidationResult: validation results
// - error: validation errors
func (f *MappingFactory) ValidateMapping(configPath string) (*ValidationResult, error) {
	// Create config loader
	configLoader := f.CreateConfigLoader()

	// Load configuration
	config, err := configLoader.LoadConfig(configPath)
	if err != nil {
		return nil, fmt.Errorf("failed to load config: %w", err)
	}

	// Validate configuration
	if err := configLoader.ValidateConfig(config); err != nil {
		validationResult := &ValidationResult{
			IsValid: false,
			Errors: []ValidationError{
				{
					Field:   "configuration",
					Message: err.Error(),
					Code:    "CONFIG_VALIDATION_FAILED",
				},
			},
		}
		return validationResult, nil
	}

	// Configuration is valid
	validationResult := &ValidationResult{
		IsValid: true,
		Warnings: []ValidationWarning{
			{
				Field:      "configuration",
				Message:    "Configuration file is valid",
				Severity:   SeverityInfo,
				Suggestion: "Ready for use in schema mapping operations",
			},
		},
	}

	return validationResult, nil
}

// ListMappingConfigs lists available mapping configuration files
//
// Return:
// - []string: list of available mapping configuration file paths
// - error: listing errors
func (f *MappingFactory) ListMappingConfigs() ([]string, error) {
	configPattern := filepath.Join(f.baseDirectory, "*"+MappingFileExtension)

	matches, err := filepath.Glob(configPattern)
	if err != nil {
		return nil, fmt.Errorf("failed to list mapping configs: %w", err)
	}

	// Convert to relative paths
	var relativePaths []string
	for _, match := range matches {
		relPath, err := filepath.Rel(f.baseDirectory, match)
		if err == nil {
			relativePaths = append(relativePaths, relPath)
		} else {
			relativePaths = append(relativePaths, match)
		}
	}

	return relativePaths, nil
}

// GetSupportedMappings returns all supported connector mapping pairs
//
// Return:
// - []ConnectorPair: list of supported connector pairs
func (f *MappingFactory) GetSupportedMappings() []ConnectorPair {
	return []ConnectorPair{
		// PostgreSQL combinations
		{Source: ConnectorTypePostgres, Target: ConnectorTypeBigQuery},
		{Source: ConnectorTypePostgres, Target: ConnectorTypeCSV},
		{Source: ConnectorTypePostgres, Target: ConnectorTypeKafka},
		{Source: ConnectorTypePostgres, Target: ConnectorTypeRestAPI},

		// BigQuery combinations
		{Source: ConnectorTypeBigQuery, Target: ConnectorTypePostgres},
		{Source: ConnectorTypeBigQuery, Target: ConnectorTypeCSV},
		{Source: ConnectorTypeBigQuery, Target: ConnectorTypeKafka},
		{Source: ConnectorTypeBigQuery, Target: ConnectorTypeRestAPI},

		// CSV combinations
		{Source: ConnectorTypeCSV, Target: ConnectorTypePostgres},
		{Source: ConnectorTypeCSV, Target: ConnectorTypeBigQuery},
		{Source: ConnectorTypeCSV, Target: ConnectorTypeKafka},
		{Source: ConnectorTypeCSV, Target: ConnectorTypeRestAPI},

		// Kafka combinations
		{Source: ConnectorTypeKafka, Target: ConnectorTypePostgres},
		{Source: ConnectorTypeKafka, Target: ConnectorTypeBigQuery},
		{Source: ConnectorTypeKafka, Target: ConnectorTypeCSV},
		{Source: ConnectorTypeKafka, Target: ConnectorTypeRestAPI},

		// REST API combinations
		{Source: ConnectorTypeRestAPI, Target: ConnectorTypePostgres},
		{Source: ConnectorTypeRestAPI, Target: ConnectorTypeBigQuery},
		{Source: ConnectorTypeRestAPI, Target: ConnectorTypeCSV},
		{Source: ConnectorTypeRestAPI, Target: ConnectorTypeKafka},
	}
}

// isConnectorPairSupported checks if a connector pair is supported
//
// Params:
// - sourceType: source connector type
// - targetType: target connector type
//
// Return:
// - bool: true if the connector pair is supported
func (f *MappingFactory) isConnectorPairSupported(sourceType, targetType string) bool {
	supportedMappings := f.GetSupportedMappings()

	for _, pair := range supportedMappings {
		if pair.Source == sourceType && pair.Target == targetType {
			return true
		}
	}

	return false
}

// buildAppliedRules creates applied rules from mapping configuration
//
// Params:
// - config: mapping configuration
//
// Return:
// - []*AppliedRule: list of applied rules
func (f *MappingFactory) buildAppliedRules(config *MappingConfig) []*AppliedRule {
	var appliedRules []*AppliedRule

	// Add type mapping rules
	for sourceType, targetType := range config.TypeMappings {
		appliedRules = append(appliedRules, &AppliedRule{
			RuleType:    RuleTypeType,
			SourceField: sourceType,
			TargetField: targetType,
			Action:      ActionMap,
			Details:     fmt.Sprintf("Type mapping: %s -> %s", sourceType, targetType),
		})
	}

	// Add field mapping rules
	for _, fieldMapping := range config.FieldMappings {
		for _, targetField := range fieldMapping.TargetFields {
			appliedRules = append(appliedRules, &AppliedRule{
				RuleType:    RuleTypeField,
				SourceField: fieldMapping.SourceField,
				TargetField: targetField,
				Action:      ActionMap,
				Details:     fieldMapping.Description,
			})
		}
	}

	// Add table mapping rule
	if config.TableMapping != nil {
		appliedRules = append(appliedRules, &AppliedRule{
			RuleType:    RuleTypeTable,
			SourceField: config.TableMapping.SourceTable,
			TargetField: config.TableMapping.TargetTable,
			Action:      ActionMap,
			Details:     fmt.Sprintf("Table mapping: %s -> %s", config.TableMapping.SourceTable, config.TableMapping.TargetTable),
		})
	}

	return appliedRules
}

// extractWarnings extracts warnings from validation result
//
// Params:
// - validationResult: validation result
//
// Return:
// - []string: list of warning messages
func (f *MappingFactory) extractWarnings(validationResult *ValidationResult) []string {
	var warnings []string

	for _, warning := range validationResult.Warnings {
		warnings = append(warnings, fmt.Sprintf("%s: %s", warning.Field, warning.Message))
	}

	for _, incompatibleType := range validationResult.IncompatibleTypes {
		warnings = append(warnings, fmt.Sprintf("Incompatible type mapping for field %s: %s -> %s (%s)",
			incompatibleType.SourceField, incompatibleType.SourceType, incompatibleType.TargetType, incompatibleType.Reason))
	}

	for _, dataLossRisk := range validationResult.DataLossRisks {
		warnings = append(warnings, fmt.Sprintf("Data loss risk for field %s (%s): %s",
			dataLossRisk.Field, dataLossRisk.RiskLevel, dataLossRisk.Description))
	}

	return warnings
}
