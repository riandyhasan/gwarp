package transform

import (
	"context"

	"github.com/riandyhasan/gwarp/pkg/types"
)

//go:generate mockery --name=Transformer --output=./mocks
type Transformer interface {
	Transform(ctx context.Context, record map[string]interface{}) (map[string]interface{}, error)
	GetName() string
	GetDescription() string
	Validate(ctx context.Context, config map[string]interface{}) error
	GetInputColumns() []string
	GetOutputColumns() []string
	TransformSchema(inputSchema *types.Schema) (*types.Schema, error)
}

//go:generate mockery --name=TransformationEngine --output=./mocks
type TransformationEngine interface {
	Initialize(ctx context.Context, config *TransformationConfig) error
	ExecuteTransformations(ctx context.Context, batch *types.Batch) (*types.Batch, error)
	GetTransformSchema(inputSchema *types.Schema) (*types.Schema, error)
	AddTransformer(transformer Transformer) error
	RemoveTransformer(name string) error
	GetTransformers() []Transformer
	ValidateConfiguration(config *TransformationConfig) error
}

//go:generate mockery --name=TransformerFactory --output=./mocks
type TransformerFactory interface {
	CreateTransformer(transformType string, config map[string]interface{}) (Transformer, error)
	GetSupportedTypes() []string
	ValidateTransformerConfig(transformType string, config map[string]interface{}) error
}

//go:generate mockery --name=TransformerRegistry --output=./mocks
type TransformerRegistry interface {
	RegisterTransformer(transformType string, factory TransformerFactory) error
	CreateTransformer(transformType string, config map[string]interface{}) (Transformer, error)
	GetSupportedTypes() []string
	IsTypeSupported(transformType string) bool
}

// TransformationConfig represents the configuration for a transformation stage
type TransformationConfig struct {
	Transformations []TransformationRule `json:"transformations" yaml:"transformations"`
	ContinueOnError bool                 `json:"continue_on_error" yaml:"continue_on_error"`
	Parallel        bool                 `json:"parallel" yaml:"parallel"`
	MaxWorkers      int                  `json:"max_workers,omitempty" yaml:"max_workers,omitempty"`
}

// TransformationRule represents a single transformation rule
type TransformationRule struct {
	Name        string                 `json:"name,omitempty" yaml:"name,omitempty"`
	Type        string                 `json:"type" yaml:"type"`
	Description string                 `json:"description,omitempty" yaml:"description,omitempty"`
	Enabled     bool                   `json:"enabled" yaml:"enabled"`
	Config      map[string]interface{} `json:"config,omitempty" yaml:"config,omitempty"`

	// Conditional execution
	Condition *TransformationCondition `json:"condition,omitempty" yaml:"condition,omitempty"`

	// Error handling
	OnError ErrorAction `json:"on_error,omitempty" yaml:"on_error,omitempty"`
}

// TransformationCondition defines when a transformation should be applied
type TransformationCondition struct {
	Expression string                 `json:"expression,omitempty" yaml:"expression,omitempty"`
	Fields     map[string]interface{} `json:"fields,omitempty" yaml:"fields,omitempty"`
}

// ErrorAction defines what to do when a transformation fails
type ErrorAction string

const (
	ErrorActionSkip     ErrorAction = "skip"     // Skip the record
	ErrorActionContinue ErrorAction = "continue" // Continue with original value
	ErrorActionFail     ErrorAction = "fail"     // Fail the entire batch
	ErrorActionDefault  ErrorAction = "default"  // Use default value
)

// TransformationResult represents the result of a transformation
type TransformationResult struct {
	Success     bool                   `json:"success"`
	Record      map[string]interface{} `json:"record,omitempty"`
	Error       error                  `json:"error,omitempty"`
	Transformed bool                   `json:"transformed"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
}

// TransformationType represents different types of transformations
type TransformationType string

const (
	// Field transformations
	TransformationTypeFieldMapping TransformationType = "field_mapping"
	TransformationTypeFieldRename  TransformationType = "field_rename"
	TransformationTypeFieldRemove  TransformationType = "field_remove"
	TransformationTypeFieldAdd     TransformationType = "field_add"
	TransformationTypeFieldCopy    TransformationType = "field_copy"

	// Value transformations
	TransformationTypeValueReplace TransformationType = "value_replace"
	TransformationTypeValueFormat  TransformationType = "value_format"
	TransformationTypeValueDefault TransformationType = "value_default"

	// Data type transformations
	TransformationTypeTypeConvert TransformationType = "type_convert"
	TransformationTypeTypeCast    TransformationType = "type_cast"

	// String transformations
	TransformationTypeStringUpper     TransformationType = "string_upper"
	TransformationTypeStringLower     TransformationType = "string_lower"
	TransformationTypeStringTrim      TransformationType = "string_trim"
	TransformationTypeStringSubstring TransformationType = "string_substring"
	TransformationTypeStringReplace   TransformationType = "string_replace"
	TransformationTypeStringRegex     TransformationType = "string_regex"

	// Date/Time transformations
	TransformationTypeDateFormat TransformationType = "date_format"
	TransformationTypeDateParse  TransformationType = "date_parse"
	TransformationTypeDateAdd    TransformationType = "date_add"

	// Numeric transformations
	TransformationTypeMathOperation TransformationType = "math_operation"
	TransformationTypeRound         TransformationType = "round"
	TransformationTypeScale         TransformationType = "scale"

	// Validation transformations
	TransformationTypeValidateEmail  TransformationType = "validate_email"
	TransformationTypeValidateURL    TransformationType = "validate_url"
	TransformationTypeValidateRegex  TransformationType = "validate_regex"
	TransformationTypeValidateRange  TransformationType = "validate_range"
	TransformationTypeValidateLength TransformationType = "validate_length"

	// Complex transformations
	TransformationTypeConditional TransformationType = "conditional"
	TransformationTypeScript      TransformationType = "script"
	TransformationTypeTemplate    TransformationType = "template"
	TransformationTypeLookup      TransformationType = "lookup"
	TransformationTypeAggregate   TransformationType = "aggregate"
)

// ValidationError represents a validation error during transformation
type ValidationError struct {
	Field       string      `json:"field"`
	Value       interface{} `json:"value"`
	Rule        string      `json:"rule"`
	Message     string      `json:"message"`
	Transformer string      `json:"transformer"`
}

// Error implements the error interface
func (e *ValidationError) Error() string {
	return e.Message
}

// TransformationMetrics contains metrics about transformation execution
type TransformationMetrics struct {
	TotalRecords       int64 `json:"total_records"`
	TransformedRecords int64 `json:"transformed_records"`
	SkippedRecords     int64 `json:"skipped_records"`
	ErrorRecords       int64 `json:"error_records"`

	TransformationCounts map[string]int64 `json:"transformation_counts"`
	ErrorCounts          map[string]int64 `json:"error_counts"`

	AverageProcessingTimeMS float64 `json:"average_processing_time_ms"`
}

// SchemaTransformation defines how a schema should be transformed
type SchemaTransformation struct {
	AddColumns    []*types.Column           `json:"add_columns,omitempty" yaml:"add_columns,omitempty"`
	RemoveColumns []string                  `json:"remove_columns,omitempty" yaml:"remove_columns,omitempty"`
	RenameColumns map[string]string         `json:"rename_columns,omitempty" yaml:"rename_columns,omitempty"`
	ChangeTypes   map[string]types.DataType `json:"change_types,omitempty" yaml:"change_types,omitempty"`
}
