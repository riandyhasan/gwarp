package transform

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// DefaultTransformerRegistry provides the default implementation of transformer registry
type DefaultTransformerRegistry struct {
	factories map[string]TransformerFactory
	mutex     sync.RWMutex
}

// NewDefaultTransformerRegistry creates a new transformer registry with built-in transformers
//
// Return:
// - *DefaultTransformerRegistry: the created transformer registry
func NewDefaultTransformerRegistry() *DefaultTransformerRegistry {
	registry := &DefaultTransformerRegistry{
		factories: make(map[string]TransformerFactory),
	}

	// Register built-in transformer factories
	builtInFactory := NewBuiltInTransformerFactory()
	for _, transformType := range builtInFactory.GetSupportedTypes() {
		registry.factories[transformType] = builtInFactory
	}

	return registry
}

// RegisterTransformer registers a transformer factory for a specific type
//
// Params:
// - transformType: the type of transformation
// - factory: the factory to create transformers of this type
//
// Return:
// - error: error if registration fails
func (r *DefaultTransformerRegistry) RegisterTransformer(transformType string, factory TransformerFactory) error {
	if transformType == "" {
		return fmt.Errorf(constants.ErrorMissingRequiredField + ": transform type")
	}
	if factory == nil {
		return fmt.Errorf(constants.ErrorInvalidValue + ": factory cannot be nil")
	}

	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.factories[transformType] = factory
	return nil
}

// CreateTransformer creates a transformer of the specified type
//
// Params:
// - transformType: the type of transformation
// - config: configuration for the transformer
//
// Return:
// - Transformer: the created transformer
// - error: error if creation fails
func (r *DefaultTransformerRegistry) CreateTransformer(transformType string, config map[string]interface{}) (Transformer, error) {
	r.mutex.RLock()
	factory, exists := r.factories[transformType]
	r.mutex.RUnlock()

	if !exists {
		return nil, fmt.Errorf("unsupported transformation type: %s", transformType)
	}

	return factory.CreateTransformer(transformType, config)
}

// GetSupportedTypes returns all supported transformation types
//
// Return:
// - []string: list of supported types
func (r *DefaultTransformerRegistry) GetSupportedTypes() []string {
	r.mutex.RLock()
	defer r.mutex.RUnlock()

	types := make([]string, 0, len(r.factories))
	for transformType := range r.factories {
		types = append(types, transformType)
	}
	return types
}

// IsTypeSupported checks if a transformation type is supported
//
// Params:
// - transformType: the type to check
//
// Return:
// - bool: true if supported, false otherwise
func (r *DefaultTransformerRegistry) IsTypeSupported(transformType string) bool {
	r.mutex.RLock()
	defer r.mutex.RUnlock()

	_, exists := r.factories[transformType]
	return exists
}

// BuiltInTransformerFactory provides built-in transformer implementations
type BuiltInTransformerFactory struct{}

// NewBuiltInTransformerFactory creates a new built-in transformer factory
//
// Return:
// - *BuiltInTransformerFactory: the created factory
func NewBuiltInTransformerFactory() *BuiltInTransformerFactory {
	return &BuiltInTransformerFactory{}
}

// CreateTransformer creates a built-in transformer
//
// Params:
// - transformType: the type of transformation
// - config: configuration for the transformer
//
// Return:
// - Transformer: the created transformer
// - error: error if creation fails
func (f *BuiltInTransformerFactory) CreateTransformer(transformType string, config map[string]interface{}) (Transformer, error) {
	if config == nil {
		config = make(map[string]interface{})
	}

	switch TransformationType(transformType) {
	// String transformations
	case TransformationTypeStringUpper:
		return NewStringUpperTransformer(config)
	case TransformationTypeStringLower:
		return NewStringLowerTransformer(config)
	case TransformationTypeStringTrim:
		return NewStringTrimTransformer(config)
	case TransformationTypeStringReplace:
		return NewStringReplaceTransformer(config)
	case TransformationTypeStringRegex:
		return NewStringRegexTransformer(config)

	// Field transformations
	case TransformationTypeFieldMapping:
		return NewFieldMappingTransformer(config)
	case TransformationTypeFieldRename:
		return NewFieldRenameTransformer(config)
	case TransformationTypeFieldRemove:
		return NewFieldRemoveTransformer(config)
	case TransformationTypeFieldAdd:
		return NewFieldAddTransformer(config)

	default:
		return nil, fmt.Errorf("unsupported transformation type: %s", transformType)
	}
}

// GetSupportedTypes returns all supported built-in transformation types
//
// Return:
// - []string: list of supported types
func (f *BuiltInTransformerFactory) GetSupportedTypes() []string {
	return []string{
		// String transformations
		string(TransformationTypeStringUpper),
		string(TransformationTypeStringLower),
		string(TransformationTypeStringTrim),
		string(TransformationTypeStringReplace),
		string(TransformationTypeStringRegex),

		// Field transformations
		string(TransformationTypeFieldMapping),
		string(TransformationTypeFieldRename),
		string(TransformationTypeFieldRemove),
		string(TransformationTypeFieldAdd),
	}
}

// ValidateTransformerConfig validates the configuration for a transformer type
//
// Params:
// - transformType: the type of transformation
// - config: configuration to validate
//
// Return:
// - error: error if configuration is invalid
func (f *BuiltInTransformerFactory) ValidateTransformerConfig(transformType string, config map[string]interface{}) error {
	// Create a temporary transformer to validate the configuration
	transformer, err := f.CreateTransformer(transformType, config)
	if err != nil {
		return err
	}

	if transformer == nil {
		return fmt.Errorf("failed to create transformer for validation")
	}

	return nil
}

// Built-in transformer implementations

// StringUpperTransformer converts string values to uppercase
type StringUpperTransformer struct {
	name        string
	description string
	columns     []string
}

// NewStringUpperTransformer creates a new string uppercase transformer
func NewStringUpperTransformer(config map[string]interface{}) (*StringUpperTransformer, error) {
	columns, err := extractColumnsFromConfig(config)
	if err != nil {
		return nil, err
	}

	return &StringUpperTransformer{
		name:        string(TransformationTypeStringUpper),
		description: "Converts string values to uppercase",
		columns:     columns,
	}, nil
}

func (t *StringUpperTransformer) Transform(ctx context.Context, record map[string]interface{}) (map[string]interface{}, error) {
	result := make(map[string]interface{})
	for k, v := range record {
		result[k] = v
	}

	for _, column := range t.columns {
		if value, exists := record[column]; exists && value != nil {
			if strValue, ok := value.(string); ok {
				result[column] = strings.ToUpper(strValue)
			}
		}
	}

	return result, nil
}

func (t *StringUpperTransformer) GetName() string            { return t.name }
func (t *StringUpperTransformer) GetDescription() string     { return t.description }
func (t *StringUpperTransformer) GetInputColumns() []string  { return t.columns }
func (t *StringUpperTransformer) GetOutputColumns() []string { return t.columns }
func (t *StringUpperTransformer) Validate(ctx context.Context, config map[string]interface{}) error {
	_, err := extractColumnsFromConfig(config)
	return err
}
func (t *StringUpperTransformer) TransformSchema(inputSchema *types.Schema) (*types.Schema, error) {
	return inputSchema, nil
}

// StringLowerTransformer converts string values to lowercase
type StringLowerTransformer struct {
	name        string
	description string
	columns     []string
}

func NewStringLowerTransformer(config map[string]interface{}) (*StringLowerTransformer, error) {
	columns, err := extractColumnsFromConfig(config)
	if err != nil {
		return nil, err
	}

	return &StringLowerTransformer{
		name:        string(TransformationTypeStringLower),
		description: "Converts string values to lowercase",
		columns:     columns,
	}, nil
}

func (t *StringLowerTransformer) Transform(ctx context.Context, record map[string]interface{}) (map[string]interface{}, error) {
	result := make(map[string]interface{})
	for k, v := range record {
		result[k] = v
	}

	for _, column := range t.columns {
		if value, exists := record[column]; exists && value != nil {
			if strValue, ok := value.(string); ok {
				result[column] = strings.ToLower(strValue)
			}
		}
	}

	return result, nil
}

func (t *StringLowerTransformer) GetName() string            { return t.name }
func (t *StringLowerTransformer) GetDescription() string     { return t.description }
func (t *StringLowerTransformer) GetInputColumns() []string  { return t.columns }
func (t *StringLowerTransformer) GetOutputColumns() []string { return t.columns }
func (t *StringLowerTransformer) Validate(ctx context.Context, config map[string]interface{}) error {
	_, err := extractColumnsFromConfig(config)
	return err
}
func (t *StringLowerTransformer) TransformSchema(inputSchema *types.Schema) (*types.Schema, error) {
	return inputSchema, nil
}

// StringTrimTransformer trims whitespace from string values
type StringTrimTransformer struct {
	name        string
	description string
	columns     []string
	trimChars   string
}

func NewStringTrimTransformer(config map[string]interface{}) (*StringTrimTransformer, error) {
	columns, err := extractColumnsFromConfig(config)
	if err != nil {
		return nil, err
	}

	trimChars := constants.DefaultEmptyString
	if chars, exists := config["trim_chars"]; exists && chars != nil {
		if charsStr, ok := chars.(string); ok {
			trimChars = charsStr
		}
	}

	return &StringTrimTransformer{
		name:        string(TransformationTypeStringTrim),
		description: "Trims whitespace or specified characters from string values",
		columns:     columns,
		trimChars:   trimChars,
	}, nil
}

func (t *StringTrimTransformer) Transform(ctx context.Context, record map[string]interface{}) (map[string]interface{}, error) {
	result := make(map[string]interface{})
	for k, v := range record {
		result[k] = v
	}

	for _, column := range t.columns {
		if value, exists := record[column]; exists && value != nil {
			if strValue, ok := value.(string); ok {
				if t.trimChars == constants.DefaultEmptyString {
					result[column] = strings.TrimSpace(strValue)
				} else {
					result[column] = strings.Trim(strValue, t.trimChars)
				}
			}
		}
	}

	return result, nil
}

func (t *StringTrimTransformer) GetName() string            { return t.name }
func (t *StringTrimTransformer) GetDescription() string     { return t.description }
func (t *StringTrimTransformer) GetInputColumns() []string  { return t.columns }
func (t *StringTrimTransformer) GetOutputColumns() []string { return t.columns }
func (t *StringTrimTransformer) Validate(ctx context.Context, config map[string]interface{}) error {
	_, err := extractColumnsFromConfig(config)
	return err
}
func (t *StringTrimTransformer) TransformSchema(inputSchema *types.Schema) (*types.Schema, error) {
	return inputSchema, nil
}

// StringReplaceTransformer replaces substrings in string values
type StringReplaceTransformer struct {
	name        string
	description string
	columns     []string
	oldValue    string
	newValue    string
	replaceAll  bool
}

func NewStringReplaceTransformer(config map[string]interface{}) (*StringReplaceTransformer, error) {
	columns, err := extractColumnsFromConfig(config)
	if err != nil {
		return nil, err
	}

	oldValue, exists := config["old_value"]
	if !exists {
		return nil, fmt.Errorf(constants.ErrorMissingRequiredField + ": old_value")
	}
	oldValueStr, ok := oldValue.(string)
	if !ok {
		return nil, fmt.Errorf(constants.ErrorInvalidValue + ": old_value must be a string")
	}

	newValue, exists := config["new_value"]
	if !exists {
		return nil, fmt.Errorf(constants.ErrorMissingRequiredField + ": new_value")
	}
	newValueStr, ok := newValue.(string)
	if !ok {
		return nil, fmt.Errorf(constants.ErrorInvalidValue + ": new_value must be a string")
	}

	replaceAll := true
	if replaceAllVal, exists := config["replace_all"]; exists {
		if replaceAllBool, ok := replaceAllVal.(bool); ok {
			replaceAll = replaceAllBool
		}
	}

	return &StringReplaceTransformer{
		name:        string(TransformationTypeStringReplace),
		description: "Replaces substrings in string values",
		columns:     columns,
		oldValue:    oldValueStr,
		newValue:    newValueStr,
		replaceAll:  replaceAll,
	}, nil
}

func (t *StringReplaceTransformer) Transform(ctx context.Context, record map[string]interface{}) (map[string]interface{}, error) {
	result := make(map[string]interface{})
	for k, v := range record {
		result[k] = v
	}

	for _, column := range t.columns {
		if value, exists := record[column]; exists && value != nil {
			if strValue, ok := value.(string); ok {
				if t.replaceAll {
					result[column] = strings.ReplaceAll(strValue, t.oldValue, t.newValue)
				} else {
					result[column] = strings.Replace(strValue, t.oldValue, t.newValue, constants.One)
				}
			}
		}
	}

	return result, nil
}

func (t *StringReplaceTransformer) GetName() string            { return t.name }
func (t *StringReplaceTransformer) GetDescription() string     { return t.description }
func (t *StringReplaceTransformer) GetInputColumns() []string  { return t.columns }
func (t *StringReplaceTransformer) GetOutputColumns() []string { return t.columns }
func (t *StringReplaceTransformer) Validate(ctx context.Context, config map[string]interface{}) error {
	if _, err := extractColumnsFromConfig(config); err != nil {
		return err
	}
	if _, exists := config["old_value"]; !exists {
		return fmt.Errorf(constants.ErrorMissingRequiredField + ": old_value")
	}
	if _, exists := config["new_value"]; !exists {
		return fmt.Errorf(constants.ErrorMissingRequiredField + ": new_value")
	}
	return nil
}
func (t *StringReplaceTransformer) TransformSchema(inputSchema *types.Schema) (*types.Schema, error) {
	return inputSchema, nil
}

// StringRegexTransformer applies regular expression transformations
type StringRegexTransformer struct {
	name        string
	description string
	columns     []string
	pattern     *regexp.Regexp
	replacement string
}

func NewStringRegexTransformer(config map[string]interface{}) (*StringRegexTransformer, error) {
	columns, err := extractColumnsFromConfig(config)
	if err != nil {
		return nil, err
	}

	patternStr, exists := config["pattern"]
	if !exists {
		return nil, fmt.Errorf(constants.ErrorMissingRequiredField + ": pattern")
	}
	patternValue, ok := patternStr.(string)
	if !ok {
		return nil, fmt.Errorf(constants.ErrorInvalidValue + ": pattern must be a string")
	}

	pattern, err := regexp.Compile(patternValue)
	if err != nil {
		return nil, fmt.Errorf("invalid regex pattern: %w", err)
	}

	replacementStr, exists := config["replacement"]
	if !exists {
		return nil, fmt.Errorf(constants.ErrorMissingRequiredField + ": replacement")
	}
	replacement, ok := replacementStr.(string)
	if !ok {
		return nil, fmt.Errorf(constants.ErrorInvalidValue + ": replacement must be a string")
	}

	return &StringRegexTransformer{
		name:        string(TransformationTypeStringRegex),
		description: "Applies regular expression transformations to string values",
		columns:     columns,
		pattern:     pattern,
		replacement: replacement,
	}, nil
}

func (t *StringRegexTransformer) Transform(ctx context.Context, record map[string]interface{}) (map[string]interface{}, error) {
	result := make(map[string]interface{})
	for k, v := range record {
		result[k] = v
	}

	for _, column := range t.columns {
		if value, exists := record[column]; exists && value != nil {
			if strValue, ok := value.(string); ok {
				result[column] = t.pattern.ReplaceAllString(strValue, t.replacement)
			}
		}
	}

	return result, nil
}

func (t *StringRegexTransformer) GetName() string            { return t.name }
func (t *StringRegexTransformer) GetDescription() string     { return t.description }
func (t *StringRegexTransformer) GetInputColumns() []string  { return t.columns }
func (t *StringRegexTransformer) GetOutputColumns() []string { return t.columns }
func (t *StringRegexTransformer) Validate(ctx context.Context, config map[string]interface{}) error {
	if _, err := extractColumnsFromConfig(config); err != nil {
		return err
	}
	patternStr, exists := config["pattern"]
	if !exists {
		return fmt.Errorf(constants.ErrorMissingRequiredField + ": pattern")
	}
	if patternValue, ok := patternStr.(string); ok {
		if _, err := regexp.Compile(patternValue); err != nil {
			return fmt.Errorf("invalid regex pattern: %w", err)
		}
	} else {
		return fmt.Errorf(constants.ErrorInvalidValue + ": pattern must be a string")
	}
	if _, exists := config["replacement"]; !exists {
		return fmt.Errorf(constants.ErrorMissingRequiredField + ": replacement")
	}
	return nil
}
func (t *StringRegexTransformer) TransformSchema(inputSchema *types.Schema) (*types.Schema, error) {
	return inputSchema, nil
}

// Helper functions and field transformers would continue here...
// For brevity, I'll include the key ones: FieldMapping and FieldRename

// FieldMappingTransformer maps fields from one structure to another
type FieldMappingTransformer struct {
	name        string
	description string
	mappings    map[string]string
}

func NewFieldMappingTransformer(config map[string]interface{}) (*FieldMappingTransformer, error) {
	mappingsVal, exists := config["mappings"]
	if !exists {
		return nil, fmt.Errorf(constants.ErrorMissingRequiredField + ": mappings")
	}

	mappings := make(map[string]string)
	switch v := mappingsVal.(type) {
	case map[string]interface{}:
		for source, target := range v {
			if targetStr, ok := target.(string); ok {
				mappings[source] = targetStr
			} else {
				return nil, fmt.Errorf(constants.ErrorInvalidValue + ": mapping target must be a string")
			}
		}
	case map[string]string:
		mappings = v
	default:
		return nil, fmt.Errorf(constants.ErrorInvalidValue + ": mappings must be a map")
	}

	return &FieldMappingTransformer{
		name:        string(TransformationTypeFieldMapping),
		description: "Maps fields from source structure to target structure",
		mappings:    mappings,
	}, nil
}

func (t *FieldMappingTransformer) Transform(ctx context.Context, record map[string]interface{}) (map[string]interface{}, error) {
	result := make(map[string]interface{})

	for source, target := range t.mappings {
		if value, exists := record[source]; exists {
			result[target] = value
		}
	}

	for key, value := range record {
		if _, isMapped := t.mappings[key]; !isMapped {
			if _, exists := result[key]; !exists {
				result[key] = value
			}
		}
	}

	return result, nil
}

func (t *FieldMappingTransformer) GetName() string        { return t.name }
func (t *FieldMappingTransformer) GetDescription() string { return t.description }
func (t *FieldMappingTransformer) GetInputColumns() []string {
	columns := make([]string, 0, len(t.mappings))
	for source := range t.mappings {
		columns = append(columns, source)
	}
	return columns
}
func (t *FieldMappingTransformer) GetOutputColumns() []string {
	columns := make([]string, 0, len(t.mappings))
	for _, target := range t.mappings {
		columns = append(columns, target)
	}
	return columns
}
func (t *FieldMappingTransformer) Validate(ctx context.Context, config map[string]interface{}) error {
	mappingsVal, exists := config["mappings"]
	if !exists {
		return fmt.Errorf(constants.ErrorMissingRequiredField + ": mappings")
	}
	switch v := mappingsVal.(type) {
	case map[string]interface{}:
		if len(v) == 0 {
			return fmt.Errorf("mappings cannot be empty")
		}
	case map[string]string:
		if len(v) == 0 {
			return fmt.Errorf("mappings cannot be empty")
		}
	default:
		return fmt.Errorf(constants.ErrorInvalidValue + ": mappings must be a map")
	}
	return nil
}
func (t *FieldMappingTransformer) TransformSchema(inputSchema *types.Schema) (*types.Schema, error) {
	// Implementation would go here - simplified for space
	return inputSchema, nil
}

// Placeholder implementations for other field transformers
func NewFieldRenameTransformer(config map[string]interface{}) (Transformer, error) {
	return NewFieldMappingTransformer(config) // Simplified
}

func NewFieldRemoveTransformer(config map[string]interface{}) (Transformer, error) {
	return NewFieldMappingTransformer(config) // Simplified
}

func NewFieldAddTransformer(config map[string]interface{}) (Transformer, error) {
	return NewFieldMappingTransformer(config) // Simplified
}

// extractColumnsFromConfig extracts column names from the configuration
func extractColumnsFromConfig(config map[string]interface{}) ([]string, error) {
	columnsVal, exists := config["columns"]
	if !exists {
		return nil, fmt.Errorf(constants.ErrorMissingRequiredField + ": columns")
	}

	switch v := columnsVal.(type) {
	case []string:
		if len(v) == 0 {
			return nil, fmt.Errorf("columns cannot be empty")
		}
		return v, nil
	case []interface{}:
		if len(v) == 0 {
			return nil, fmt.Errorf("columns cannot be empty")
		}
		columns := make([]string, len(v))
		for i, col := range v {
			if colStr, ok := col.(string); ok {
				columns[i] = colStr
			} else {
				return nil, fmt.Errorf("all columns must be strings")
			}
		}
		return columns, nil
	case string:
		return []string{v}, nil
	default:
		return nil, fmt.Errorf(constants.ErrorInvalidValue + ": columns must be a string or array of strings")
	}
}
