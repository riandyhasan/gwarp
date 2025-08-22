package mapping

import (
	"fmt"
	"strings"

	"github.com/riandyhasan/gwarp/internal/utils"
)

// MultiConnectorTypeMapper handles type mapping between all supported connectors
type MultiConnectorTypeMapper struct {
	mappingRegistry map[string]map[string]string
}

// NewMultiConnectorTypeMapper creates a new multi-connector type mapper
//
// Return:
// - *MultiConnectorTypeMapper: configured type mapper instance
func NewMultiConnectorTypeMapper() *MultiConnectorTypeMapper {
	mapper := &MultiConnectorTypeMapper{
		mappingRegistry: make(map[string]map[string]string),
	}

	mapper.initializeAllMappings()
	return mapper
}

// MapType converts a data type from source connector to target connector
//
// Params:
// - sourceType: the source data type to convert
// - sourceConnectorType: the source connector type
// - targetConnectorType: the target connector type
//
// Return:
// - string: the mapped data type for target connector
// - error: conversion errors or unsupported type mapping
func (m *MultiConnectorTypeMapper) MapType(sourceType string, sourceConnectorType, targetConnectorType string) (string, error) {
	sourceType = utils.CleanTypeName(sourceType)

	// Get mapping for the connector pair
	mappingKey := m.getMappingKey(sourceConnectorType, targetConnectorType)
	mapping, exists := m.mappingRegistry[mappingKey]
	if !exists {
		return "", fmt.Errorf("%s: %s -> %s", ErrorUnsupportedConnectorPair, sourceConnectorType, targetConnectorType)
	}

	// Handle parameterized types
	baseType := m.extractBaseType(sourceType)

	if targetType, exists := mapping[baseType]; exists {
		return m.handleParameterizedMapping(sourceType, targetType, sourceConnectorType, targetConnectorType)
	}

	// Try standard type mapping if direct mapping not found
	if standardType := m.getStandardType(sourceType, sourceConnectorType); standardType != "" {
		if targetType := m.mapFromStandardType(standardType, targetConnectorType); targetType != "" {
			return m.handleParameterizedMapping(sourceType, targetType, sourceConnectorType, targetConnectorType)
		}
	}

	return "", fmt.Errorf("%s: %s type '%s' to %s", ErrorTypeConversionFailed, sourceConnectorType, sourceType, targetConnectorType)
}

// GetMappingInfo provides detailed information about a type mapping
//
// Params:
// - sourceType: the source data type
// - sourceConnectorType: the source connector type
// - targetConnectorType: the target connector type
//
// Return:
// - *TypeMappingInfo: detailed mapping information
// - error: errors retrieving mapping information
func (m *MultiConnectorTypeMapper) GetMappingInfo(sourceType string, sourceConnectorType, targetConnectorType string) (*TypeMappingInfo, error) {
	targetType, err := m.MapType(sourceType, sourceConnectorType, targetConnectorType)
	if err != nil {
		return nil, err
	}

	info := &TypeMappingInfo{
		SourceType:  sourceType,
		TargetType:  targetType,
		IsLossless:  m.isLosslessConversion(sourceType, targetType, sourceConnectorType, targetConnectorType),
		Examples:    m.getMappingExamples(sourceType, targetType, sourceConnectorType, targetConnectorType),
		Description: fmt.Sprintf("Maps %s %s to %s %s", sourceConnectorType, sourceType, targetConnectorType, targetType),
	}

	return info, nil
}

// IsCompatible checks if a type mapping is compatible between connectors
//
// Params:
// - sourceType: the source data type
// - sourceConnectorType: the source connector type
// - targetConnectorType: the target connector type
//
// Return:
// - bool: true if mapping is compatible, false otherwise
func (m *MultiConnectorTypeMapper) IsCompatible(sourceType string, sourceConnectorType, targetConnectorType string) bool {
	_, err := m.MapType(sourceType, sourceConnectorType, targetConnectorType)
	return err == nil
}

// initializeAllMappings sets up all connector-to-connector type mappings
func (m *MultiConnectorTypeMapper) initializeAllMappings() {
	// PostgreSQL -> BigQuery
	m.setMapping(ConnectorTypePostgres, ConnectorTypeBigQuery, map[string]string{
		PostgresTypeBigint:          BigQueryTypeInt64,
		PostgresTypeInteger:         BigQueryTypeInt64,
		PostgresTypeSmallint:        BigQueryTypeInt64,
		PostgresTypeSerial:          BigQueryTypeInt64,
		PostgresTypeBigserial:       BigQueryTypeInt64,
		PostgresTypeNumeric:         BigQueryTypeNumeric,
		PostgresTypeReal:            BigQueryTypeFloat64,
		PostgresTypeDoublePrecision: BigQueryTypeFloat64,
		PostgresTypeText:            BigQueryTypeString,
		PostgresTypeVarchar:         BigQueryTypeString,
		PostgresTypeChar:            BigQueryTypeString,
		PostgresTypeBoolean:         BigQueryTypeBool,
		PostgresTypeDate:            BigQueryTypeDate,
		PostgresTypeTimestamp:       BigQueryTypeTimestamp,
		PostgresTypeTimestamptz:     BigQueryTypeTimestamp,
		PostgresTypeTime:            BigQueryTypeTime,
		PostgresTypeTimetz:          BigQueryTypeTime,
		PostgresTypeUUID:            BigQueryTypeString,
		PostgresTypeJson:            BigQueryTypeJSON,
		PostgresTypeJsonb:           BigQueryTypeJSON,
		PostgresTypeBytea:           BigQueryTypeBytes,
	})

	// BigQuery -> PostgreSQL
	m.setMapping(ConnectorTypeBigQuery, ConnectorTypePostgres, map[string]string{
		BigQueryTypeInt64:      PostgresTypeBigint,
		BigQueryTypeFloat64:    PostgresTypeDoublePrecision,
		BigQueryTypeNumeric:    PostgresTypeNumeric,
		BigQueryTypeBignumeric: PostgresTypeNumeric,
		BigQueryTypeString:     PostgresTypeText,
		BigQueryTypeBool:       PostgresTypeBoolean,
		BigQueryTypeBytes:      PostgresTypeBytea,
		BigQueryTypeDate:       PostgresTypeDate,
		BigQueryTypeDatetime:   PostgresTypeTimestamp,
		BigQueryTypeTime:       PostgresTypeTime,
		BigQueryTypeTimestamp:  PostgresTypeTimestamptz,
		BigQueryTypeJSON:       PostgresTypeJsonb,
	})

	// PostgreSQL -> CSV
	m.setMapping(ConnectorTypePostgres, ConnectorTypeCSV, map[string]string{
		PostgresTypeBigint:          CSVTypeInteger,
		PostgresTypeInteger:         CSVTypeInteger,
		PostgresTypeSmallint:        CSVTypeInteger,
		PostgresTypeSerial:          CSVTypeInteger,
		PostgresTypeBigserial:       CSVTypeInteger,
		PostgresTypeNumeric:         CSVTypeNumber,
		PostgresTypeReal:            CSVTypeFloat,
		PostgresTypeDoublePrecision: CSVTypeFloat,
		PostgresTypeText:            CSVTypeString,
		PostgresTypeVarchar:         CSVTypeString,
		PostgresTypeChar:            CSVTypeString,
		PostgresTypeBoolean:         CSVTypeBoolean,
		PostgresTypeDate:            CSVTypeDate,
		PostgresTypeTimestamp:       CSVTypeTimestamp,
		PostgresTypeTimestamptz:     CSVTypeTimestamp,
		PostgresTypeTime:            CSVTypeString,
		PostgresTypeTimetz:          CSVTypeString,
		PostgresTypeUUID:            CSVTypeString,
		PostgresTypeJson:            CSVTypeText,
		PostgresTypeJsonb:           CSVTypeText,
		PostgresTypeBytea:           CSVTypeString,
	})

	// CSV -> PostgreSQL
	m.setMapping(ConnectorTypeCSV, ConnectorTypePostgres, map[string]string{
		CSVTypeInteger:   PostgresTypeBigint,
		CSVTypeFloat:     PostgresTypeDoublePrecision,
		CSVTypeNumber:    PostgresTypeNumeric,
		CSVTypeString:    PostgresTypeText,
		CSVTypeText:      PostgresTypeText,
		CSVTypeBoolean:   PostgresTypeBoolean,
		CSVTypeDate:      PostgresTypeDate,
		CSVTypeTimestamp: PostgresTypeTimestamp,
	})

	// BigQuery -> CSV
	m.setMapping(ConnectorTypeBigQuery, ConnectorTypeCSV, map[string]string{
		BigQueryTypeInt64:      CSVTypeInteger,
		BigQueryTypeFloat64:    CSVTypeFloat,
		BigQueryTypeNumeric:    CSVTypeNumber,
		BigQueryTypeBignumeric: CSVTypeNumber,
		BigQueryTypeString:     CSVTypeString,
		BigQueryTypeBool:       CSVTypeBoolean,
		BigQueryTypeBytes:      CSVTypeString,
		BigQueryTypeDate:       CSVTypeDate,
		BigQueryTypeDatetime:   CSVTypeTimestamp,
		BigQueryTypeTime:       CSVTypeString,
		BigQueryTypeTimestamp:  CSVTypeTimestamp,
		BigQueryTypeJSON:       CSVTypeText,
	})

	// CSV -> BigQuery
	m.setMapping(ConnectorTypeCSV, ConnectorTypeBigQuery, map[string]string{
		CSVTypeInteger:   BigQueryTypeInt64,
		CSVTypeFloat:     BigQueryTypeFloat64,
		CSVTypeNumber:    BigQueryTypeNumeric,
		CSVTypeString:    BigQueryTypeString,
		CSVTypeText:      BigQueryTypeString,
		CSVTypeBoolean:   BigQueryTypeBool,
		CSVTypeDate:      BigQueryTypeDate,
		CSVTypeTimestamp: BigQueryTypeTimestamp,
	})

	// PostgreSQL -> Kafka
	m.setMapping(ConnectorTypePostgres, ConnectorTypeKafka, map[string]string{
		PostgresTypeBigint:          KafkaTypeLong,
		PostgresTypeInteger:         KafkaTypeInt,
		PostgresTypeSmallint:        KafkaTypeInt,
		PostgresTypeSerial:          KafkaTypeInt,
		PostgresTypeBigserial:       KafkaTypeLong,
		PostgresTypeNumeric:         KafkaTypeDouble,
		PostgresTypeReal:            KafkaTypeFloat,
		PostgresTypeDoublePrecision: KafkaTypeDouble,
		PostgresTypeText:            KafkaTypeString,
		PostgresTypeVarchar:         KafkaTypeString,
		PostgresTypeChar:            KafkaTypeString,
		PostgresTypeBoolean:         KafkaTypeBoolean,
		PostgresTypeDate:            KafkaTypeString,
		PostgresTypeTimestamp:       KafkaTypeString,
		PostgresTypeTimestamptz:     KafkaTypeString,
		PostgresTypeTime:            KafkaTypeString,
		PostgresTypeTimetz:          KafkaTypeString,
		PostgresTypeUUID:            KafkaTypeString,
		PostgresTypeJson:            KafkaTypeString,
		PostgresTypeJsonb:           KafkaTypeString,
		PostgresTypeBytea:           KafkaTypeBytes,
	})

	// Kafka -> PostgreSQL
	m.setMapping(ConnectorTypeKafka, ConnectorTypePostgres, map[string]string{
		KafkaTypeString:  PostgresTypeText,
		KafkaTypeInt:     PostgresTypeInteger,
		KafkaTypeLong:    PostgresTypeBigint,
		KafkaTypeFloat:   PostgresTypeReal,
		KafkaTypeDouble:  PostgresTypeDoublePrecision,
		KafkaTypeBoolean: PostgresTypeBoolean,
		KafkaTypeBytes:   PostgresTypeBytea,
		KafkaTypeNull:    PostgresTypeText,
	})

	// BigQuery -> Kafka
	m.setMapping(ConnectorTypeBigQuery, ConnectorTypeKafka, map[string]string{
		BigQueryTypeInt64:      KafkaTypeLong,
		BigQueryTypeFloat64:    KafkaTypeDouble,
		BigQueryTypeNumeric:    KafkaTypeDouble,
		BigQueryTypeBignumeric: KafkaTypeDouble,
		BigQueryTypeString:     KafkaTypeString,
		BigQueryTypeBool:       KafkaTypeBoolean,
		BigQueryTypeBytes:      KafkaTypeBytes,
		BigQueryTypeDate:       KafkaTypeString,
		BigQueryTypeDatetime:   KafkaTypeString,
		BigQueryTypeTime:       KafkaTypeString,
		BigQueryTypeTimestamp:  KafkaTypeString,
		BigQueryTypeJSON:       KafkaTypeString,
	})

	// Kafka -> BigQuery
	m.setMapping(ConnectorTypeKafka, ConnectorTypeBigQuery, map[string]string{
		KafkaTypeString:  BigQueryTypeString,
		KafkaTypeInt:     BigQueryTypeInt64,
		KafkaTypeLong:    BigQueryTypeInt64,
		KafkaTypeFloat:   BigQueryTypeFloat64,
		KafkaTypeDouble:  BigQueryTypeFloat64,
		KafkaTypeBoolean: BigQueryTypeBool,
		KafkaTypeBytes:   BigQueryTypeBytes,
		KafkaTypeNull:    BigQueryTypeString,
	})

	// CSV -> Kafka
	m.setMapping(ConnectorTypeCSV, ConnectorTypeKafka, map[string]string{
		CSVTypeInteger:   KafkaTypeLong,
		CSVTypeFloat:     KafkaTypeDouble,
		CSVTypeNumber:    KafkaTypeDouble,
		CSVTypeString:    KafkaTypeString,
		CSVTypeText:      KafkaTypeString,
		CSVTypeBoolean:   KafkaTypeBoolean,
		CSVTypeDate:      KafkaTypeString,
		CSVTypeTimestamp: KafkaTypeString,
	})

	// Kafka -> CSV
	m.setMapping(ConnectorTypeKafka, ConnectorTypeCSV, map[string]string{
		KafkaTypeString:  CSVTypeString,
		KafkaTypeInt:     CSVTypeInteger,
		KafkaTypeLong:    CSVTypeInteger,
		KafkaTypeFloat:   CSVTypeFloat,
		KafkaTypeDouble:  CSVTypeFloat,
		KafkaTypeBoolean: CSVTypeBoolean,
		KafkaTypeBytes:   CSVTypeString,
		KafkaTypeNull:    CSVTypeString,
	})

	// PostgreSQL -> REST API
	m.setMapping(ConnectorTypePostgres, ConnectorTypeRestAPI, map[string]string{
		PostgresTypeBigint:          RestAPITypeInteger,
		PostgresTypeInteger:         RestAPITypeInteger,
		PostgresTypeSmallint:        RestAPITypeInteger,
		PostgresTypeSerial:          RestAPITypeInteger,
		PostgresTypeBigserial:       RestAPITypeInteger,
		PostgresTypeNumeric:         RestAPITypeNumber,
		PostgresTypeReal:            RestAPITypeNumber,
		PostgresTypeDoublePrecision: RestAPITypeNumber,
		PostgresTypeText:            RestAPITypeString,
		PostgresTypeVarchar:         RestAPITypeString,
		PostgresTypeChar:            RestAPITypeString,
		PostgresTypeBoolean:         RestAPITypeBoolean,
		PostgresTypeDate:            RestAPITypeString,
		PostgresTypeTimestamp:       RestAPITypeString,
		PostgresTypeTimestamptz:     RestAPITypeString,
		PostgresTypeTime:            RestAPITypeString,
		PostgresTypeTimetz:          RestAPITypeString,
		PostgresTypeUUID:            RestAPITypeString,
		PostgresTypeJson:            RestAPITypeObject,
		PostgresTypeJsonb:           RestAPITypeObject,
		PostgresTypeBytea:           RestAPITypeString,
	})

	// REST API -> PostgreSQL
	m.setMapping(ConnectorTypeRestAPI, ConnectorTypePostgres, map[string]string{
		RestAPITypeString:  PostgresTypeText,
		RestAPITypeNumber:  PostgresTypeNumeric,
		RestAPITypeInteger: PostgresTypeBigint,
		RestAPITypeBoolean: PostgresTypeBoolean,
		RestAPITypeArray:   PostgresTypeJson,
		RestAPITypeObject:  PostgresTypeJsonb,
		RestAPITypeNull:    PostgresTypeText,
	})

	// BigQuery -> REST API
	m.setMapping(ConnectorTypeBigQuery, ConnectorTypeRestAPI, map[string]string{
		BigQueryTypeInt64:      RestAPITypeInteger,
		BigQueryTypeFloat64:    RestAPITypeNumber,
		BigQueryTypeNumeric:    RestAPITypeNumber,
		BigQueryTypeBignumeric: RestAPITypeNumber,
		BigQueryTypeString:     RestAPITypeString,
		BigQueryTypeBool:       RestAPITypeBoolean,
		BigQueryTypeBytes:      RestAPITypeString,
		BigQueryTypeDate:       RestAPITypeString,
		BigQueryTypeDatetime:   RestAPITypeString,
		BigQueryTypeTime:       RestAPITypeString,
		BigQueryTypeTimestamp:  RestAPITypeString,
		BigQueryTypeJSON:       RestAPITypeObject,
		BigQueryTypeArray:      RestAPITypeArray,
		BigQueryTypeStruct:     RestAPITypeObject,
	})

	// REST API -> BigQuery
	m.setMapping(ConnectorTypeRestAPI, ConnectorTypeBigQuery, map[string]string{
		RestAPITypeString:  BigQueryTypeString,
		RestAPITypeNumber:  BigQueryTypeFloat64,
		RestAPITypeInteger: BigQueryTypeInt64,
		RestAPITypeBoolean: BigQueryTypeBool,
		RestAPITypeArray:   BigQueryTypeArray,
		RestAPITypeObject:  BigQueryTypeStruct,
		RestAPITypeNull:    BigQueryTypeString,
	})

	// CSV -> REST API
	m.setMapping(ConnectorTypeCSV, ConnectorTypeRestAPI, map[string]string{
		CSVTypeInteger:   RestAPITypeInteger,
		CSVTypeFloat:     RestAPITypeNumber,
		CSVTypeNumber:    RestAPITypeNumber,
		CSVTypeString:    RestAPITypeString,
		CSVTypeText:      RestAPITypeString,
		CSVTypeBoolean:   RestAPITypeBoolean,
		CSVTypeDate:      RestAPITypeString,
		CSVTypeTimestamp: RestAPITypeString,
	})

	// REST API -> CSV
	m.setMapping(ConnectorTypeRestAPI, ConnectorTypeCSV, map[string]string{
		RestAPITypeString:  CSVTypeString,
		RestAPITypeNumber:  CSVTypeFloat,
		RestAPITypeInteger: CSVTypeInteger,
		RestAPITypeBoolean: CSVTypeBoolean,
		RestAPITypeArray:   CSVTypeText,
		RestAPITypeObject:  CSVTypeText,
		RestAPITypeNull:    CSVTypeString,
	})

	// Kafka -> REST API
	m.setMapping(ConnectorTypeKafka, ConnectorTypeRestAPI, map[string]string{
		KafkaTypeString:  RestAPITypeString,
		KafkaTypeInt:     RestAPITypeInteger,
		KafkaTypeLong:    RestAPITypeInteger,
		KafkaTypeFloat:   RestAPITypeNumber,
		KafkaTypeDouble:  RestAPITypeNumber,
		KafkaTypeBoolean: RestAPITypeBoolean,
		KafkaTypeBytes:   RestAPITypeString,
		KafkaTypeArray:   RestAPITypeArray,
		KafkaTypeMap:     RestAPITypeObject,
		KafkaTypeRecord:  RestAPITypeObject,
		KafkaTypeNull:    RestAPITypeNull,
	})

	// REST API -> Kafka
	m.setMapping(ConnectorTypeRestAPI, ConnectorTypeKafka, map[string]string{
		RestAPITypeString:  KafkaTypeString,
		RestAPITypeNumber:  KafkaTypeDouble,
		RestAPITypeInteger: KafkaTypeLong,
		RestAPITypeBoolean: KafkaTypeBoolean,
		RestAPITypeArray:   KafkaTypeArray,
		RestAPITypeObject:  KafkaTypeRecord,
		RestAPITypeNull:    KafkaTypeNull,
	})
}

// setMapping sets a type mapping for a connector pair
//
// Params:
// - sourceConnector: source connector type
// - targetConnector: target connector type
// - mappings: type mappings
func (m *MultiConnectorTypeMapper) setMapping(sourceConnector, targetConnector string, mappings map[string]string) {
	key := m.getMappingKey(sourceConnector, targetConnector)
	m.mappingRegistry[key] = mappings
}

// getMappingKey creates a unique key for a connector pair
//
// Params:
// - sourceConnector: source connector type
// - targetConnector: target connector type
//
// Return:
// - string: unique mapping key
func (m *MultiConnectorTypeMapper) getMappingKey(sourceConnector, targetConnector string) string {
	return fmt.Sprintf("%s->%s", sourceConnector, targetConnector)
}

// extractBaseType extracts the base type from a parameterized type
//
// Params:
// - fullType: the full type definition (e.g., "varchar(255)")
//
// Return:
// - string: the base type name (e.g., "varchar")
func (m *MultiConnectorTypeMapper) extractBaseType(fullType string) string {
	if idx := strings.Index(fullType, "("); idx != -1 {
		return strings.ToLower(strings.TrimSpace(fullType[:idx]))
	}
	return strings.ToLower(strings.TrimSpace(fullType))
}

// handleParameterizedMapping handles mapping of parameterized types
//
// Params:
// - sourceType: the source type with parameters
// - targetBaseType: the target base type
// - sourceConnector: source connector type
// - targetConnector: target connector type
//
// Return:
// - string: the complete mapped type with appropriate parameters
// - error: parameter handling errors
func (m *MultiConnectorTypeMapper) handleParameterizedMapping(sourceType, targetBaseType, sourceConnector, targetConnector string) (string, error) {
	// Handle numeric types with precision and scale
	if strings.Contains(sourceType, "(") && m.isNumericType(targetBaseType) {
		params := utils.ExtractTypeParameters(sourceType)
		if len(params) > 0 {
			precision, scale := m.adjustPrecisionScale(params, targetConnector)
			if scale > 0 {
				return fmt.Sprintf("%s(%d,%d)", targetBaseType, precision, scale), nil
			}
			return fmt.Sprintf("%s(%d)", targetBaseType, precision), nil
		}
	}

	// Handle varchar/string length constraints
	if strings.Contains(sourceType, "(") && m.isStringType(targetBaseType) {
		switch targetConnector {
		case ConnectorTypeBigQuery, ConnectorTypeRestAPI, ConnectorTypeKafka:
			// These connectors don't need/support length constraints
			return targetBaseType, nil
		case ConnectorTypePostgres:
			// PostgreSQL can preserve length constraints
			return sourceType, nil
		case ConnectorTypeCSV:
			// CSV doesn't need length constraints but we return base type
			return targetBaseType, nil
		default:
			// Default to preserving the constraint
			return sourceType, nil
		}
	}

	return targetBaseType, nil
}

// isNumericType checks if a type is numeric
//
// Params:
// - typeName: type name to check
//
// Return:
// - bool: true if numeric type
func (m *MultiConnectorTypeMapper) isNumericType(typeName string) bool {
	numericTypes := []string{
		PostgresTypeNumeric, BigQueryTypeNumeric, BigQueryTypeBignumeric,
		CSVTypeNumber, CSVTypeFloat, KafkaTypeDouble, KafkaTypeFloat,
		RestAPITypeNumber,
	}

	for _, numType := range numericTypes {
		if typeName == numType {
			return true
		}
	}
	return false
}

// isStringType checks if a type is string-based
//
// Params:
// - typeName: type name to check
//
// Return:
// - bool: true if string type
func (m *MultiConnectorTypeMapper) isStringType(typeName string) bool {
	stringTypes := []string{
		PostgresTypeText, PostgresTypeVarchar, PostgresTypeChar,
		BigQueryTypeString, CSVTypeString, CSVTypeText,
		KafkaTypeString, RestAPITypeString,
	}

	for _, strType := range stringTypes {
		if typeName == strType {
			return true
		}
	}
	return false
}

// adjustPrecisionScale adjusts precision and scale for target connector limits
//
// Params:
// - params: extracted type parameters
// - targetConnector: target connector type
//
// Return:
// - int: adjusted precision
// - int: adjusted scale
func (m *MultiConnectorTypeMapper) adjustPrecisionScale(params []int, targetConnector string) (int, int) {
	precision := DefaultNumericPrecision
	scale := DefaultNumericScale

	if len(params) > 0 {
		precision = params[0]
	}
	if len(params) > 1 {
		scale = params[1]
	}

	// Apply connector-specific limits
	switch targetConnector {
	case ConnectorTypeBigQuery:
		if precision > BigQueryNumericMaxPrecision {
			precision = BigQueryNumericMaxPrecision
		}
		if scale > BigQueryNumericMaxScale {
			scale = BigQueryNumericMaxScale
		}
	case ConnectorTypePostgres:
		if precision > PostgresNumericMaxPrecision {
			precision = PostgresNumericMaxPrecision
		}
		if scale > PostgresNumericMaxScale {
			scale = PostgresNumericMaxScale
		}
	case ConnectorTypeCSV:
		// CSV doesn't have strict precision limits, but reasonable bounds
		if precision > 20 {
			precision = 20
		}
		if scale > 10 {
			scale = 10
		}
	case ConnectorTypeKafka:
		// Kafka (Avro) double type doesn't have precision/scale constraints
		// Convert to appropriate floating point representation
		precision = 15 // IEEE 754 double precision
		scale = 0      // No fixed scale for double
	case ConnectorTypeRestAPI:
		// JSON number type, use reasonable limits
		if precision > 15 {
			precision = 15
		}
		if scale > 8 {
			scale = 8
		}
	}

	return precision, scale
}

// getStandardType converts connector-specific type to standard type
//
// Params:
// - connectorType: connector-specific type
// - connectorName: connector name
//
// Return:
// - string: standard type name
func (m *MultiConnectorTypeMapper) getStandardType(connectorType, connectorName string) string {
	normalizedType := strings.ToLower(strings.TrimSpace(connectorType))
	baseType := m.extractBaseType(normalizedType)

	// Map connector-specific types to our standard types
	switch connectorName {
	case ConnectorTypePostgres:
		return m.postgresTypeToStandard(baseType)
	case ConnectorTypeBigQuery:
		return m.bigQueryTypeToStandard(baseType)
	case ConnectorTypeCSV:
		return m.csvTypeToStandard(baseType)
	case ConnectorTypeKafka:
		return m.kafkaTypeToStandard(baseType)
	case ConnectorTypeRestAPI:
		return m.restAPITypeToStandard(baseType)
	}

	return ""
}

// mapFromStandardType converts standard type to connector-specific type
//
// Params:
// - standardType: standard type name
// - connectorName: target connector name
//
// Return:
// - string: connector-specific type
func (m *MultiConnectorTypeMapper) mapFromStandardType(standardType, connectorName string) string {
	switch connectorName {
	case ConnectorTypePostgres:
		return m.standardTypeToPostgres(standardType)
	case ConnectorTypeBigQuery:
		return m.standardTypeToBigQuery(standardType)
	case ConnectorTypeCSV:
		return m.standardTypeToCSV(standardType)
	case ConnectorTypeKafka:
		return m.standardTypeToKafka(standardType)
	case ConnectorTypeRestAPI:
		return m.standardTypeToRestAPI(standardType)
	}

	return ""
}

// Helper functions for standard type conversions
func (m *MultiConnectorTypeMapper) postgresTypeToStandard(postgresType string) string {
	switch postgresType {
	case PostgresTypeBigint, PostgresTypeInteger, PostgresTypeSmallint, PostgresTypeSerial, PostgresTypeBigserial:
		return "int64"
	case PostgresTypeNumeric:
		return "decimal"
	case PostgresTypeReal, PostgresTypeDoublePrecision:
		return "float64"
	case PostgresTypeText, PostgresTypeVarchar, PostgresTypeChar, PostgresTypeUUID:
		return "string"
	case PostgresTypeBoolean:
		return "bool"
	case PostgresTypeDate:
		return "date"
	case PostgresTypeTimestamp, PostgresTypeTimestamptz:
		return "timestamp"
	case PostgresTypeTime, PostgresTypeTimetz:
		return "time"
	case PostgresTypeJson, PostgresTypeJsonb:
		return "json"
	case PostgresTypeBytea:
		return "binary"
	}
	return ""
}

func (m *MultiConnectorTypeMapper) bigQueryTypeToStandard(bigQueryType string) string {
	switch strings.ToLower(bigQueryType) {
	case strings.ToLower(BigQueryTypeInt64):
		return "int64"
	case strings.ToLower(BigQueryTypeFloat64):
		return "float64"
	case strings.ToLower(BigQueryTypeNumeric), strings.ToLower(BigQueryTypeBignumeric):
		return "decimal"
	case strings.ToLower(BigQueryTypeString):
		return "string"
	case strings.ToLower(BigQueryTypeBool):
		return "bool"
	case strings.ToLower(BigQueryTypeDate):
		return "date"
	case strings.ToLower(BigQueryTypeTimestamp):
		return "timestamp"
	case strings.ToLower(BigQueryTypeTime):
		return "time"
	case strings.ToLower(BigQueryTypeJSON):
		return "json"
	case strings.ToLower(BigQueryTypeBytes):
		return "binary"
	}
	return ""
}

func (m *MultiConnectorTypeMapper) csvTypeToStandard(csvType string) string {
	switch csvType {
	case CSVTypeInteger:
		return "int64"
	case CSVTypeFloat, CSVTypeNumber:
		return "float64"
	case CSVTypeString, CSVTypeText:
		return "string"
	case CSVTypeBoolean:
		return "bool"
	case CSVTypeDate:
		return "date"
	case CSVTypeTimestamp:
		return "timestamp"
	}
	return ""
}

func (m *MultiConnectorTypeMapper) kafkaTypeToStandard(kafkaType string) string {
	switch kafkaType {
	case KafkaTypeInt, KafkaTypeLong:
		return "int64"
	case KafkaTypeFloat, KafkaTypeDouble:
		return "float64"
	case KafkaTypeString:
		return "string"
	case KafkaTypeBoolean:
		return "bool"
	case KafkaTypeBytes:
		return "binary"
	}
	return ""
}

func (m *MultiConnectorTypeMapper) restAPITypeToStandard(restAPIType string) string {
	switch restAPIType {
	case RestAPITypeInteger:
		return "int64"
	case RestAPITypeNumber:
		return "float64"
	case RestAPITypeString:
		return "string"
	case RestAPITypeBoolean:
		return "bool"
	}
	return ""
}

func (m *MultiConnectorTypeMapper) standardTypeToPostgres(standardType string) string {
	switch standardType {
	case "int64":
		return PostgresTypeBigint
	case "decimal":
		return PostgresTypeNumeric
	case "float64":
		return PostgresTypeDoublePrecision
	case "string":
		return PostgresTypeText
	case "bool":
		return PostgresTypeBoolean
	case "date":
		return PostgresTypeDate
	case "timestamp":
		return PostgresTypeTimestamptz
	case "time":
		return PostgresTypeTime
	case "json":
		return PostgresTypeJsonb
	case "binary":
		return PostgresTypeBytea
	}
	return ""
}

func (m *MultiConnectorTypeMapper) standardTypeToBigQuery(standardType string) string {
	switch standardType {
	case "int64":
		return BigQueryTypeInt64
	case "decimal":
		return BigQueryTypeNumeric
	case "float64":
		return BigQueryTypeFloat64
	case "string":
		return BigQueryTypeString
	case "bool":
		return BigQueryTypeBool
	case "date":
		return BigQueryTypeDate
	case "timestamp":
		return BigQueryTypeTimestamp
	case "time":
		return BigQueryTypeTime
	case "json":
		return BigQueryTypeJSON
	case "binary":
		return BigQueryTypeBytes
	}
	return ""
}

func (m *MultiConnectorTypeMapper) standardTypeToCSV(standardType string) string {
	switch standardType {
	case "int64":
		return CSVTypeInteger
	case "decimal", "float64":
		return CSVTypeFloat
	case "string":
		return CSVTypeString
	case "bool":
		return CSVTypeBoolean
	case "date":
		return CSVTypeDate
	case "timestamp":
		return CSVTypeTimestamp
	}
	return ""
}

func (m *MultiConnectorTypeMapper) standardTypeToKafka(standardType string) string {
	switch standardType {
	case "int64":
		return KafkaTypeLong
	case "decimal", "float64":
		return KafkaTypeDouble
	case "string":
		return KafkaTypeString
	case "bool":
		return KafkaTypeBoolean
	case "binary":
		return KafkaTypeBytes
	}
	return ""
}

func (m *MultiConnectorTypeMapper) standardTypeToRestAPI(standardType string) string {
	switch standardType {
	case "int64":
		return RestAPITypeInteger
	case "decimal", "float64":
		return RestAPITypeNumber
	case "string":
		return RestAPITypeString
	case "bool":
		return RestAPITypeBoolean
	}
	return ""
}

// isLosslessConversion determines if a type conversion is lossless
//
// Params:
// - sourceType: source data type
// - targetType: target data type
// - sourceConnector: source connector type
// - targetConnector: target connector type
//
// Return:
// - bool: true if conversion is lossless
func (m *MultiConnectorTypeMapper) isLosslessConversion(sourceType, targetType, sourceConnector, targetConnector string) bool {
	// Define lossless conversions for each connector pair
	losslessKey := fmt.Sprintf("%s->%s", sourceConnector, targetConnector)
	typeKey := fmt.Sprintf("%s->%s", sourceType, targetType)

	losslessConversions := map[string]map[string]bool{
		"postgres->bigquery": {
			"bigint->INT64":        true,
			"integer->INT64":       true,
			"text->STRING":         true,
			"boolean->BOOL":        true,
			"date->DATE":           true,
			"jsonb->JSON":          true,
			"timestamp->TIMESTAMP": true,
		},
		"bigquery->postgres": {
			"INT64->bigint":          true,
			"STRING->text":           true,
			"BOOL->boolean":          true,
			"DATE->date":             true,
			"JSON->jsonb":            true,
			"TIMESTAMP->timestamptz": true,
		},
		"postgres->csv": {
			"text->string":     true,
			"boolean->boolean": true,
			"date->date":       true,
		},
		"csv->postgres": {
			"string->text":     true,
			"boolean->boolean": true,
			"date->date":       true,
		},
		"bigquery->csv": {
			"STRING->string": true,
			"BOOL->boolean":  true,
			"DATE->date":     true,
		},
		"csv->bigquery": {
			"string->STRING": true,
			"boolean->BOOL":  true,
			"date->DATE":     true,
		},
		"kafka->restapi": {
			"string->string":   true,
			"boolean->boolean": true,
		},
		"restapi->kafka": {
			"string->string":   true,
			"boolean->boolean": true,
		},
	}

	if conversions, exists := losslessConversions[losslessKey]; exists {
		return conversions[typeKey]
	}

	return false
}

// getMappingExamples provides example values for type conversion
//
// Params:
// - sourceType: source data type
// - targetType: target data type
// - sourceConnector: source connector type
// - targetConnector: target connector type
//
// Return:
// - []MappingExample: list of example conversions
func (m *MultiConnectorTypeMapper) getMappingExamples(sourceType, targetType, sourceConnector, targetConnector string) []MappingExample {
	examples := make([]MappingExample, 0)

	// PostgreSQL to BigQuery examples
	if sourceConnector == ConnectorTypePostgres && targetConnector == ConnectorTypeBigQuery {
		switch {
		case sourceType == PostgresTypeBigint && targetType == BigQueryTypeInt64:
			examples = append(examples, MappingExample{
				SourceValue: int64(9223372036854775807),
				TargetValue: int64(9223372036854775807),
				Notes:       "Direct mapping, no data loss",
			})
		case sourceType == PostgresTypeText && targetType == BigQueryTypeString:
			examples = append(examples, MappingExample{
				SourceValue: "Sample text data",
				TargetValue: "Sample text data",
				Notes:       "Direct string mapping",
			})
		case sourceType == PostgresTypeNumeric && targetType == BigQueryTypeNumeric:
			examples = append(examples, MappingExample{
				SourceValue: "123.456789",
				TargetValue: "123.456789",
				Notes:       "Precision may be adjusted based on limits",
			})
		}
	}

	// PostgreSQL to CSV examples
	if sourceConnector == ConnectorTypePostgres && targetConnector == ConnectorTypeCSV {
		switch {
		case sourceType == PostgresTypeBigint && targetType == CSVTypeInteger:
			examples = append(examples, MappingExample{
				SourceValue: int64(123456789),
				TargetValue: "123456789",
				Notes:       "PostgreSQL bigint to CSV integer string",
			})
		case sourceType == PostgresTypeBoolean && targetType == CSVTypeBoolean:
			examples = append(examples, MappingExample{
				SourceValue: true,
				TargetValue: "true",
				Notes:       "Boolean to string representation",
			})
		}
	}

	// BigQuery to Kafka examples
	if sourceConnector == ConnectorTypeBigQuery && targetConnector == ConnectorTypeKafka {
		switch {
		case sourceType == BigQueryTypeInt64 && targetType == KafkaTypeLong:
			examples = append(examples, MappingExample{
				SourceValue: int64(123456789),
				TargetValue: int64(123456789),
				Notes:       "BigQuery INT64 to Kafka long (Avro)",
			})
		case sourceType == BigQueryTypeString && targetType == KafkaTypeString:
			examples = append(examples, MappingExample{
				SourceValue: "event data",
				TargetValue: "event data",
				Notes:       "Direct string mapping for Kafka",
			})
		}
	}

	// CSV to REST API examples
	if sourceConnector == ConnectorTypeCSV && targetConnector == ConnectorTypeRestAPI {
		switch {
		case sourceType == CSVTypeInteger && targetType == RestAPITypeInteger:
			examples = append(examples, MappingExample{
				SourceValue: "12345",
				TargetValue: 12345,
				Notes:       "CSV string to JSON integer",
			})
		case sourceType == CSVTypeString && targetType == RestAPITypeString:
			examples = append(examples, MappingExample{
				SourceValue: "product name",
				TargetValue: "product name",
				Notes:       "Direct string mapping for API",
			})
		}
	}

	// Kafka to REST API examples
	if sourceConnector == ConnectorTypeKafka && targetConnector == ConnectorTypeRestAPI {
		switch {
		case sourceType == KafkaTypeRecord && targetType == RestAPITypeObject:
			examples = append(examples, MappingExample{
				SourceValue: map[string]interface{}{"id": 123, "name": "order"},
				TargetValue: map[string]interface{}{"id": 123, "name": "order"},
				Notes:       "Avro record to JSON object",
			})
		case sourceType == KafkaTypeArray && targetType == RestAPITypeArray:
			examples = append(examples, MappingExample{
				SourceValue: []interface{}{1, 2, 3},
				TargetValue: []interface{}{1, 2, 3},
				Notes:       "Array structure preserved",
			})
		}
	}

	return examples
}
