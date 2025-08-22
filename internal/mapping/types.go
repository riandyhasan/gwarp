package mapping

import (
	"time"

	"github.com/riandyhasan/gwarp/pkg/types"
)

// MappingConfig represents a complete schema mapping configuration file
type MappingConfig struct {
	Version       string              `json:"version" yaml:"version"`
	Name          string              `json:"name" yaml:"name"`
	Description   string              `json:"description,omitempty" yaml:"description,omitempty"`
	SourceType    string              `json:"source_type" yaml:"source_type"`
	TargetType    string              `json:"target_type" yaml:"target_type"`
	TypeMappings  map[string]string   `json:"type_mappings,omitempty" yaml:"type_mappings,omitempty"`
	FieldMappings []*FieldMappingRule `json:"field_mappings,omitempty" yaml:"field_mappings,omitempty"`
	TableMapping  *TableMappingRule   `json:"table_mapping,omitempty" yaml:"table_mapping,omitempty"`
	Options       *MappingOptions     `json:"options,omitempty" yaml:"options,omitempty"`
	CreatedAt     time.Time           `json:"created_at,omitempty" yaml:"created_at,omitempty"`
	UpdatedAt     time.Time           `json:"updated_at,omitempty" yaml:"updated_at,omitempty"`
}

// FieldMappingRule defines how a source field should be mapped to target field(s)
type FieldMappingRule struct {
	SourceField  string            `json:"source_field" yaml:"source_field"`
	TargetFields []string          `json:"target_fields" yaml:"target_fields"`
	Transform    string            `json:"transform,omitempty" yaml:"transform,omitempty"`
	DefaultValue interface{}       `json:"default_value,omitempty" yaml:"default_value,omitempty"`
	Required     bool              `json:"required,omitempty" yaml:"required,omitempty"`
	TypeOverride string            `json:"type_override,omitempty" yaml:"type_override,omitempty"`
	Constraints  map[string]string `json:"constraints,omitempty" yaml:"constraints,omitempty"`
	Description  string            `json:"description,omitempty" yaml:"description,omitempty"`
}

// TableMappingRule defines how source table should be mapped to target table
type TableMappingRule struct {
	SourceTable     string            `json:"source_table" yaml:"source_table"`
	TargetTable     string            `json:"target_table" yaml:"target_table"`
	TargetNamespace string            `json:"target_namespace,omitempty" yaml:"target_namespace,omitempty"`
	PartitionBy     []string          `json:"partition_by,omitempty" yaml:"partition_by,omitempty"`
	ClusterBy       []string          `json:"cluster_by,omitempty" yaml:"cluster_by,omitempty"`
	Properties      map[string]string `json:"properties,omitempty" yaml:"properties,omitempty"`
}

// MappingOptions defines global mapping behavior options
type MappingOptions struct {
	DropIncompatibleFields bool   `json:"drop_incompatible_fields,omitempty" yaml:"drop_incompatible_fields,omitempty"`
	StrictTypeMapping      bool   `json:"strict_type_mapping,omitempty" yaml:"strict_type_mapping,omitempty"`
	PreservePrecision      bool   `json:"preserve_precision,omitempty" yaml:"preserve_precision,omitempty"`
	HandleNulls            string `json:"handle_nulls,omitempty" yaml:"handle_nulls,omitempty"`
	DateTimeFormat         string `json:"datetime_format,omitempty" yaml:"datetime_format,omitempty"`
}

// ValidationResult contains the results of schema mapping validation
type ValidationResult struct {
	IsValid           bool                   `json:"is_valid"`
	Warnings          []ValidationWarning    `json:"warnings,omitempty"`
	Errors            []ValidationError      `json:"errors,omitempty"`
	IncompatibleTypes []IncompatibleTypeInfo `json:"incompatible_types,omitempty"`
	DataLossRisks     []DataLossRisk         `json:"data_loss_risks,omitempty"`
}

// ValidationWarning represents a non-critical validation issue
type ValidationWarning struct {
	Field      string `json:"field"`
	Message    string `json:"message"`
	Severity   string `json:"severity"`
	Suggestion string `json:"suggestion,omitempty"`
}

// ValidationError represents a critical validation issue
type ValidationError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
	Code    string `json:"code"`
}

// IncompatibleTypeInfo contains information about incompatible type mappings
type IncompatibleTypeInfo struct {
	SourceField string   `json:"source_field"`
	SourceType  string   `json:"source_type"`
	TargetType  string   `json:"target_type"`
	Reason      string   `json:"reason"`
	Suggestions []string `json:"suggestions,omitempty"`
}

// DataLossRisk identifies potential data loss scenarios
type DataLossRisk struct {
	Field       string `json:"field"`
	RiskLevel   string `json:"risk_level"`
	Description string `json:"description"`
	Impact      string `json:"impact"`
}

// ConnectorPair represents a supported mapping between two connector types
type ConnectorPair struct {
	Source string `json:"source"`
	Target string `json:"target"`
}

// TypeMappingInfo provides detailed information about a type mapping
type TypeMappingInfo struct {
	SourceType      string            `json:"source_type"`
	TargetType      string            `json:"target_type"`
	IsLossless      bool              `json:"is_lossless"`
	RequiresOptions bool              `json:"requires_options"`
	Options         map[string]string `json:"options,omitempty"`
	Description     string            `json:"description,omitempty"`
	Examples        []MappingExample  `json:"examples,omitempty"`
}

// MappingExample shows example values for type conversion
type MappingExample struct {
	SourceValue interface{} `json:"source_value"`
	TargetValue interface{} `json:"target_value"`
	Notes       string      `json:"notes,omitempty"`
}

// SchemaConversionResult contains the result of a schema conversion operation
type SchemaConversionResult struct {
	MappedSchema     *types.Schema     `json:"mapped_schema"`
	ValidationResult *ValidationResult `json:"validation_result"`
	AppliedRules     []*AppliedRule    `json:"applied_rules"`
	Warnings         []string          `json:"warnings,omitempty"`
}

// AppliedRule tracks which mapping rules were applied during conversion
type AppliedRule struct {
	RuleType    string      `json:"rule_type"`
	SourceField string      `json:"source_field,omitempty"`
	TargetField string      `json:"target_field,omitempty"`
	Action      string      `json:"action"`
	Details     interface{} `json:"details,omitempty"`
}
