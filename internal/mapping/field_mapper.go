package mapping

import (
	"fmt"
	"strings"

	"github.com/riandyhasan/gwarp/internal/utils"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// DefaultFieldMapper provides field-level mapping capabilities
type DefaultFieldMapper struct{}

// NewDefaultFieldMapper creates a new default field mapper
//
// Return:
// - *DefaultFieldMapper: configured field mapper instance
func NewDefaultFieldMapper() *DefaultFieldMapper {
	return &DefaultFieldMapper{}
}

// MapField maps a source column to target columns using explicit field mapping rules
//
// Params:
// - sourceColumn: the source column to map
// - fieldMappingRules: explicit field mapping rules
//
// Return:
// - []*types.Column: mapped columns (can be one-to-many or many-to-one)
// - error: field mapping errors
func (m *DefaultFieldMapper) MapField(sourceColumn *types.Column, fieldMappingRules []*FieldMappingRule) ([]*types.Column, error) {
	if sourceColumn == nil {
		return nil, fmt.Errorf("%s: source column is nil", ErrorFieldMappingFailed)
	}

	if len(fieldMappingRules) == 0 {
		return nil, fmt.Errorf("%s: no field mapping rules provided", ErrorFieldMappingFailed)
	}

	var mappedColumns []*types.Column

	for _, rule := range fieldMappingRules {
		columns, err := m.applyFieldMappingRule(sourceColumn, rule)
		if err != nil {
			return nil, fmt.Errorf("failed to apply field mapping rule for %s: %w", sourceColumn.Name, err)
		}
		mappedColumns = append(mappedColumns, columns...)
	}

	return mappedColumns, nil
}

// ValidateFieldMapping validates compatibility between source and target columns
//
// Params:
// - sourceColumn: the source column
// - targetColumns: the target columns
//
// Return:
// - error: validation errors
func (m *DefaultFieldMapper) ValidateFieldMapping(sourceColumn *types.Column, targetColumns []*types.Column) error {
	if sourceColumn == nil {
		return fmt.Errorf("source column cannot be nil")
	}

	if len(targetColumns) == 0 {
		return fmt.Errorf("at least one target column is required")
	}

	// Validate that target columns have valid names
	for i, targetColumn := range targetColumns {
		if targetColumn == nil {
			return fmt.Errorf("target column at index %d is nil", i)
		}

		if utils.IsEmpty(targetColumn.Name) {
			return fmt.Errorf("target column at index %d has empty name", i)
		}

		if utils.IsEmpty(targetColumn.DataType) {
			return fmt.Errorf("target column '%s' has empty data type", targetColumn.Name)
		}
	}

	return nil
}

// applyFieldMappingRule applies a single field mapping rule to create target columns
//
// Params:
// - sourceColumn: the source column
// - rule: the field mapping rule to apply
//
// Return:
// - []*types.Column: resulting target columns
// - error: rule application errors
func (m *DefaultFieldMapper) applyFieldMappingRule(sourceColumn *types.Column, rule *FieldMappingRule) ([]*types.Column, error) {
	if rule.SourceField != sourceColumn.Name {
		return nil, fmt.Errorf("rule source field '%s' does not match column name '%s'", rule.SourceField, sourceColumn.Name)
	}

	if len(rule.TargetFields) == 0 {
		return nil, fmt.Errorf("rule must specify at least one target field")
	}

	var targetColumns []*types.Column

	for i, targetFieldName := range rule.TargetFields {
		targetColumn, err := m.createTargetColumn(sourceColumn, targetFieldName, rule, i)
		if err != nil {
			return nil, fmt.Errorf("failed to create target column '%s': %w", targetFieldName, err)
		}
		targetColumns = append(targetColumns, targetColumn)
	}

	return targetColumns, nil
}

// createTargetColumn creates a target column based on source column and mapping rule
//
// Params:
// - sourceColumn: the source column
// - targetFieldName: name of the target field
// - rule: the field mapping rule
// - index: index of the target field in the rule
//
// Return:
// - *types.Column: created target column
// - error: column creation errors
func (m *DefaultFieldMapper) createTargetColumn(sourceColumn *types.Column, targetFieldName string, rule *FieldMappingRule, index int) (*types.Column, error) {
	if utils.IsEmpty(targetFieldName) {
		return nil, fmt.Errorf("target field name cannot be empty")
	}

	// Start with a copy of the source column
	targetColumn := &types.Column{
		Name:         targetFieldName,
		DataType:     sourceColumn.DataType,
		StandardType: sourceColumn.StandardType,
		Nullable:     sourceColumn.Nullable,
		DefaultValue: sourceColumn.DefaultValue,
		MaxLength:    sourceColumn.MaxLength,
		Precision:    sourceColumn.Precision,
		Scale:        sourceColumn.Scale,
		IsPrimaryKey: sourceColumn.IsPrimaryKey,
		IsUnique:     sourceColumn.IsUnique,
		IsIndexed:    sourceColumn.IsIndexed,
		Position:     sourceColumn.Position + index,
		Description:  rule.Description,
		Tags:         sourceColumn.Tags,
	}

	// Apply rule-specific overrides
	if err := m.applyRuleOverrides(targetColumn, rule); err != nil {
		return nil, fmt.Errorf("failed to apply rule overrides: %w", err)
	}

	// Apply transformations
	if err := m.applyFieldTransformation(targetColumn, rule); err != nil {
		return nil, fmt.Errorf("failed to apply field transformation: %w", err)
	}

	return targetColumn, nil
}

// applyRuleOverrides applies rule-specific overrides to the target column
//
// Params:
// - targetColumn: the target column to modify
// - rule: the field mapping rule
//
// Return:
// - error: override application errors
func (m *DefaultFieldMapper) applyRuleOverrides(targetColumn *types.Column, rule *FieldMappingRule) error {
	// Apply type override
	if rule.TypeOverride != "" {
		targetColumn.DataType = rule.TypeOverride

		// Try to determine standard type from override
		standardType := m.inferStandardType(rule.TypeOverride)
		if standardType != "" {
			targetColumn.StandardType = types.DataType(standardType)
		}
	}

	// Apply required constraint
	if rule.Required {
		targetColumn.Nullable = false
	}

	// Apply default value
	if rule.DefaultValue != nil {
		targetColumn.DefaultValue = fmt.Sprintf("%v", rule.DefaultValue)
	}

	// Apply constraints
	if err := m.applyConstraints(targetColumn, rule.Constraints); err != nil {
		return fmt.Errorf("failed to apply constraints: %w", err)
	}

	return nil
}

// applyFieldTransformation applies data transformation to the field
//
// Params:
// - targetColumn: the target column to modify
// - rule: the field mapping rule
//
// Return:
// - error: transformation application errors
func (m *DefaultFieldMapper) applyFieldTransformation(targetColumn *types.Column, rule *FieldMappingRule) error {
	if rule.Transform == "" || rule.Transform == TransformNone {
		return nil
	}

	switch rule.Transform {
	case TransformUpperCase:
		m.applyStringTransform(targetColumn, "UPPER")
	case TransformLowerCase:
		m.applyStringTransform(targetColumn, "LOWER")
	case TransformTrim:
		m.applyStringTransform(targetColumn, "TRIM")
	case TransformConcat:
		// Concat transformation would need additional parameters
		return fmt.Errorf("concat transformation requires additional configuration")
	case TransformSplit:
		// Split transformation would create multiple columns
		return fmt.Errorf("split transformation should be handled at the rule level")
	case TransformDefault:
		// Already handled in applyRuleOverrides
		return nil
	case TransformCustom:
		// Custom transformations would need additional implementation
		return fmt.Errorf("custom transformation not implemented")
	default:
		return fmt.Errorf("%s: unsupported transformation '%s'", ErrorInvalidTransformation, rule.Transform)
	}

	return nil
}

// applyStringTransform applies string transformation metadata to column
//
// Params:
// - targetColumn: the target column to modify
// - transformFunction: the transformation function name
func (m *DefaultFieldMapper) applyStringTransform(targetColumn *types.Column, transformFunction string) {
	// Add transformation information to column tags
	if targetColumn.Tags == nil {
		targetColumn.Tags = make([]string, 0)
	}

	transformTag := fmt.Sprintf("transform:%s", transformFunction)
	targetColumn.Tags = append(targetColumn.Tags, transformTag)
}

// applyConstraints applies field constraints to the target column
//
// Params:
// - targetColumn: the target column to modify
// - constraints: constraint definitions
//
// Return:
// - error: constraint application errors
func (m *DefaultFieldMapper) applyConstraints(targetColumn *types.Column, constraints map[string]string) error {
	if len(constraints) == 0 {
		return nil
	}

	for constraintName, constraintValue := range constraints {
		switch strings.ToLower(constraintName) {
		case "max_length", "maxlength":
			if targetColumn.StandardType == types.DataTypeString || targetColumn.StandardType == types.DataTypeText {
				if length := m.parseIntValue(constraintValue); length > 0 {
					maxLength := int64(length)
					targetColumn.MaxLength = &maxLength
				}
			}
		case "precision":
			if targetColumn.StandardType == types.DataTypeDecimal || targetColumn.StandardType == types.DataTypeFloat64 {
				if precision := m.parseIntValue(constraintValue); precision > 0 {
					targetColumn.Precision = &precision
				}
			}
		case "scale":
			if targetColumn.StandardType == types.DataTypeDecimal {
				if scale := m.parseIntValue(constraintValue); scale >= 0 {
					targetColumn.Scale = &scale
				}
			}
		case "unique":
			if m.parseBoolValue(constraintValue) {
				targetColumn.IsUnique = true
			}
		case "indexed":
			if m.parseBoolValue(constraintValue) {
				targetColumn.IsIndexed = true
			}
		case "primary_key", "primarykey":
			if m.parseBoolValue(constraintValue) {
				targetColumn.IsPrimaryKey = true
				targetColumn.Nullable = false
			}
		default:
			// Unknown constraint - add as tag
			constraintTag := fmt.Sprintf("constraint:%s=%s", constraintName, constraintValue)
			if targetColumn.Tags == nil {
				targetColumn.Tags = make([]string, 0)
			}
			targetColumn.Tags = append(targetColumn.Tags, constraintTag)
		}
	}

	return nil
}

// inferStandardType infers standard type from connector-specific type
//
// Params:
// - connectorType: connector-specific type name
//
// Return:
// - string: inferred standard type
func (m *DefaultFieldMapper) inferStandardType(connectorType string) string {
	normalizedType := strings.ToLower(strings.TrimSpace(connectorType))

	// Use comprehensive mapping for all connector types
	switch {
	// PostgreSQL types
	case normalizedType == PostgresTypeBigint || normalizedType == PostgresTypeInteger ||
		normalizedType == PostgresTypeSmallint || normalizedType == PostgresTypeSerial ||
		normalizedType == PostgresTypeBigserial:
		return string(types.DataTypeInt64)
	case normalizedType == PostgresTypeReal || normalizedType == PostgresTypeDoublePrecision:
		return string(types.DataTypeFloat64)
	case normalizedType == PostgresTypeNumeric:
		return string(types.DataTypeDecimal)
	case normalizedType == PostgresTypeText || normalizedType == PostgresTypeVarchar ||
		normalizedType == PostgresTypeChar || normalizedType == PostgresTypeUUID:
		return string(types.DataTypeString)
	case normalizedType == PostgresTypeBoolean:
		return string(types.DataTypeBool)
	case normalizedType == PostgresTypeDate:
		return string(types.DataTypeDate)
	case normalizedType == PostgresTypeTimestamp || normalizedType == PostgresTypeTimestamptz:
		return string(types.DataTypeTimestamp)
	case normalizedType == PostgresTypeTime || normalizedType == PostgresTypeTimetz:
		return string(types.DataTypeTime)
	case normalizedType == PostgresTypeJson || normalizedType == PostgresTypeJsonb:
		return string(types.DataTypeJSON)
	case normalizedType == PostgresTypeBytea:
		return string(types.DataTypeBinary)

	// BigQuery types
	case normalizedType == strings.ToLower(BigQueryTypeInt64):
		return string(types.DataTypeInt64)
	case normalizedType == strings.ToLower(BigQueryTypeFloat64):
		return string(types.DataTypeFloat64)
	case normalizedType == strings.ToLower(BigQueryTypeNumeric) ||
		normalizedType == strings.ToLower(BigQueryTypeBignumeric):
		return string(types.DataTypeDecimal)
	case normalizedType == strings.ToLower(BigQueryTypeString):
		return string(types.DataTypeString)
	case normalizedType == strings.ToLower(BigQueryTypeBool):
		return string(types.DataTypeBool)
	case normalizedType == strings.ToLower(BigQueryTypeDate):
		return string(types.DataTypeDate)
	case normalizedType == strings.ToLower(BigQueryTypeTimestamp):
		return string(types.DataTypeTimestamp)
	case normalizedType == strings.ToLower(BigQueryTypeTime):
		return string(types.DataTypeTime)
	case normalizedType == strings.ToLower(BigQueryTypeJSON):
		return string(types.DataTypeJSON)
	case normalizedType == strings.ToLower(BigQueryTypeBytes):
		return string(types.DataTypeBinary)

	// CSV types
	case normalizedType == CSVTypeInteger:
		return string(types.DataTypeInt64)
	case normalizedType == CSVTypeFloat || normalizedType == CSVTypeNumber:
		return string(types.DataTypeFloat64)
	case normalizedType == CSVTypeString || normalizedType == CSVTypeText:
		return string(types.DataTypeString)
	case normalizedType == CSVTypeBoolean:
		return string(types.DataTypeBool)
	case normalizedType == CSVTypeDate:
		return string(types.DataTypeDate)
	case normalizedType == CSVTypeTimestamp:
		return string(types.DataTypeTimestamp)

	// Kafka types
	case normalizedType == KafkaTypeInt || normalizedType == KafkaTypeLong:
		return string(types.DataTypeInt64)
	case normalizedType == KafkaTypeFloat || normalizedType == KafkaTypeDouble:
		return string(types.DataTypeFloat64)
	case normalizedType == KafkaTypeString:
		return string(types.DataTypeString)
	case normalizedType == KafkaTypeBoolean:
		return string(types.DataTypeBool)
	case normalizedType == KafkaTypeBytes:
		return string(types.DataTypeBinary)
	case normalizedType == KafkaTypeArray:
		return string(types.DataTypeArray)
	case normalizedType == KafkaTypeRecord:
		return string(types.DataTypeJSON)

	// REST API types
	case normalizedType == RestAPITypeInteger:
		return string(types.DataTypeInt64)
	case normalizedType == RestAPITypeNumber:
		return string(types.DataTypeFloat64)
	case normalizedType == RestAPITypeString:
		return string(types.DataTypeString)
	case normalizedType == RestAPITypeBoolean:
		return string(types.DataTypeBool)
	case normalizedType == RestAPITypeArray:
		return string(types.DataTypeArray)
	case normalizedType == RestAPITypeObject:
		return string(types.DataTypeJSON)
	}

	return string(types.DataTypeString) // Default fallback
}

// parseIntValue parses a string value as integer
//
// Params:
// - value: string value to parse
//
// Return:
// - int: parsed integer value, 0 if parsing fails
func (m *DefaultFieldMapper) parseIntValue(value string) int {
	var intValue int
	if _, err := fmt.Sscanf(value, "%d", &intValue); err == nil {
		return intValue
	}
	return 0
}

// parseBoolValue parses a string value as boolean
//
// Params:
// - value: string value to parse
//
// Return:
// - bool: parsed boolean value
func (m *DefaultFieldMapper) parseBoolValue(value string) bool {
	normalizedValue := strings.ToLower(strings.TrimSpace(value))
	return normalizedValue == "true" || normalizedValue == "1" || normalizedValue == "yes" || normalizedValue == "on"
}
