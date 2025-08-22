package mapping

import (
	"context"

	"github.com/riandyhasan/gwarp/pkg/types"
)

// SchemaMapper provides schema mapping capabilities between different connector types
//
// Params:
// - sourceSchema: the source schema to map from
// - targetConnectorType: the target connector type to map to
// - mappingConfig: optional explicit mapping configuration
//
// Return:
// - *types.Schema: the mapped schema for the target connector
// - error: mapping errors or incompatibility issues
type SchemaMapper interface {
	MapSchema(ctx context.Context, sourceSchema *types.Schema, targetConnectorType string, mappingConfig *MappingConfig) (*types.Schema, error)
	ValidateMapping(ctx context.Context, sourceSchema *types.Schema, targetSchema *types.Schema) (*ValidationResult, error)
	GetSupportedMappings() []ConnectorPair
}

// TypeMapper provides data type mapping between connector types
//
// Params:
// - sourceType: the source data type to convert
// - sourceConnectorType: the source connector type
// - targetConnectorType: the target connector type
//
// Return:
// - string: the mapped data type for target connector
// - error: conversion errors or unsupported type mapping
type TypeMapper interface {
	MapType(sourceType string, sourceConnectorType, targetConnectorType string) (string, error)
	GetMappingInfo(sourceType string, sourceConnectorType, targetConnectorType string) (*TypeMappingInfo, error)
	IsCompatible(sourceType string, sourceConnectorType, targetConnectorType string) bool
}

// FieldMapper provides field-level mapping capabilities
//
// Params:
// - sourceColumn: the source column to map
// - fieldMappingRules: explicit field mapping rules
//
// Return:
// - []*types.Column: mapped columns (can be one-to-many or many-to-one)
// - error: field mapping errors
type FieldMapper interface {
	MapField(sourceColumn *types.Column, fieldMappingRules []*FieldMappingRule) ([]*types.Column, error)
	ValidateFieldMapping(sourceColumn *types.Column, targetColumns []*types.Column) error
}

// MappingConfigLoader loads and manages mapping configuration files
//
// Params:
// - configPath: path to the mapping configuration file
//
// Return:
// - *MappingConfig: loaded mapping configuration
// - error: loading or parsing errors
type MappingConfigLoader interface {
	LoadConfig(configPath string) (*MappingConfig, error)
	SaveConfig(config *MappingConfig, configPath string) error
	ValidateConfig(config *MappingConfig) error
}
