package csv

import (
	"context"
	"fmt"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	DefaultSchemaTableName = "csv_table"
	MinSampleSize          = 10
	MaxSampleSize          = 10000
)

const (
	ErrorNoDataFound    = "no data found in file"
	ErrorSchemaRequired = "schema is required"
)

type CSVSchemaDetector struct {
	reader FileReader
}

func NewSchemaDetector(reader FileReader) *CSVSchemaDetector {
	return &CSVSchemaDetector{
		reader: reader,
	}
}

func (d *CSVSchemaDetector) DetectSchema(ctx context.Context, filePath string, sampleSize int) (*types.Schema, error) {
	if sampleSize < MinSampleSize || sampleSize > MaxSampleSize {
		return nil, fmt.Errorf(ErrorInvalidSampleSize)
	}

	if err := d.reader.Open(ctx, filePath); err != nil {
		return nil, fmt.Errorf("failed to open file: %w", err)
	}
	defer d.reader.Close()

	headers, err := d.reader.GetHeaders()
	if err != nil {
		return nil, fmt.Errorf("failed to get headers: %w", err)
	}

	records, err := d.reader.Read(ctx, sampleSize)
	if err != nil {
		return nil, fmt.Errorf("failed to read sample data: %w", err)
	}

	if len(records) == 0 {
		return nil, fmt.Errorf(ErrorNoDataFound)
	}

	columnTypes := d.GetColumnTypes(records)
	columns := d.buildColumns(headers, columnTypes, records)

	tableName := d.extractTableName(filePath)

	schema := &types.Schema{
		TableName: tableName,
		Columns:   columns,
		RowCount:  int64(len(records)),
	}

	return schema, nil
}

func (d *CSVSchemaDetector) ValidateSchema(ctx context.Context, schema *types.Schema, filePath string) error {
	if schema == nil {
		return fmt.Errorf(ErrorSchemaRequired)
	}

	if err := d.reader.Open(ctx, filePath); err != nil {
		return fmt.Errorf("failed to open file: %w", err)
	}
	defer d.reader.Close()

	headers, err := d.reader.GetHeaders()
	if err != nil {
		return fmt.Errorf("failed to get headers: %w", err)
	}

	if len(schema.Columns) != len(headers) {
		return fmt.Errorf("schema column count (%d) does not match file headers (%d)",
			len(schema.Columns), len(headers))
	}

	for i, column := range schema.Columns {
		if i < len(headers) && column.Name != headers[i] {
			return fmt.Errorf("schema column name '%s' does not match header '%s' at position %d",
				column.Name, headers[i], i)
		}
	}

	return nil
}

func (d *CSVSchemaDetector) GetColumnTypes(records []map[string]interface{}) map[string]types.DataType {
	if len(records) == 0 {
		return make(map[string]types.DataType)
	}

	columnSamples := make(map[string][]interface{})

	for _, record := range records {
		for columnName, value := range record {
			if value != nil {
				columnSamples[columnName] = append(columnSamples[columnName], value)
			}
		}
	}

	columnTypes := make(map[string]types.DataType)
	for columnName, samples := range columnSamples {
		columnTypes[columnName] = d.detectColumnType(samples)
	}

	return columnTypes
}

func (d *CSVSchemaDetector) detectColumnType(samples []interface{}) types.DataType {
	if len(samples) == 0 {
		return types.DataTypeString
	}

	typeCounts := make(map[types.DataType]int)

	for _, sample := range samples {
		detectedType := d.detectValueType(sample)
		typeCounts[detectedType]++
	}

	return d.selectMostLikelyType(typeCounts)
}

func (d *CSVSchemaDetector) detectValueType(value interface{}) types.DataType {
	if value == nil {
		return types.DataTypeNull
	}

	str := fmt.Sprintf("%v", value)
	str = strings.TrimSpace(str)

	if str == "" {
		return types.DataTypeNull
	}

	if d.isBool(str) {
		return types.DataTypeBool
	}

	if d.isInteger(str) {
		return types.DataTypeInt64
	}

	if d.isFloat(str) {
		return types.DataTypeFloat64
	}

	if d.isDate(str) {
		return types.DataTypeDate
	}

	if d.isTimestamp(str) {
		return types.DataTypeTimestamp
	}

	if d.isUUID(str) {
		return types.DataTypeUUID
	}

	return types.DataTypeString
}

func (d *CSVSchemaDetector) selectMostLikelyType(typeCounts map[types.DataType]int) types.DataType {
	if len(typeCounts) == 0 {
		return types.DataTypeString
	}

	typeHierarchy := []types.DataType{
		types.DataTypeBool,
		types.DataTypeInt64,
		types.DataTypeFloat64,
		types.DataTypeDate,
		types.DataTypeTimestamp,
		types.DataTypeUUID,
		types.DataTypeString,
	}

	total := 0
	for _, count := range typeCounts {
		total += count
	}

	for _, dataType := range typeHierarchy {
		if count, exists := typeCounts[dataType]; exists {
			confidence := float64(count) / float64(total)
			if confidence >= 0.8 {
				return dataType
			}
		}
	}

	maxCount := 0
	var mostCommonType types.DataType = types.DataTypeString

	for dataType, count := range typeCounts {
		if count > maxCount {
			maxCount = count
			mostCommonType = dataType
		}
	}

	return mostCommonType
}

func (d *CSVSchemaDetector) buildColumns(headers []string, columnTypes map[string]types.DataType, records []map[string]interface{}) []*types.Column {
	var columns []*types.Column

	for i, header := range headers {
		dataType, exists := columnTypes[header]
		if !exists {
			dataType = types.DataTypeString
		}

		column := &types.Column{
			Name:         header,
			DataType:     d.mapToPostgresType(dataType),
			StandardType: dataType,
			Nullable:     d.isColumnNullable(header, records),
			Position:     i + 1,
		}

		if dataType == types.DataTypeString {
			maxLength := d.getMaxStringLength(header, records)
			if maxLength > 0 {
				column.MaxLength = &maxLength
			}
		}

		columns = append(columns, column)
	}

	return columns
}

func (d *CSVSchemaDetector) mapToPostgresType(standardType types.DataType) string {
	switch standardType {
	case types.DataTypeBool:
		return "boolean"
	case types.DataTypeInt64:
		return "bigint"
	case types.DataTypeFloat64:
		return "double precision"
	case types.DataTypeDate:
		return "date"
	case types.DataTypeTimestamp:
		return "timestamp"
	case types.DataTypeUUID:
		return "uuid"
	default:
		return "text"
	}
}

func (d *CSVSchemaDetector) isColumnNullable(columnName string, records []map[string]interface{}) bool {
	for _, record := range records {
		if value, exists := record[columnName]; !exists || value == nil || fmt.Sprintf("%v", value) == "" {
			return true
		}
	}
	return false
}

func (d *CSVSchemaDetector) getMaxStringLength(columnName string, records []map[string]interface{}) int64 {
	maxLength := int64(0)

	for _, record := range records {
		if value, exists := record[columnName]; exists && value != nil {
			length := int64(len(fmt.Sprintf("%v", value)))
			if length > maxLength {
				maxLength = length
			}
		}
	}

	return maxLength
}

func (d *CSVSchemaDetector) extractTableName(filePath string) string {
	fileName := filepath.Base(filePath)
	ext := filepath.Ext(fileName)
	tableName := strings.TrimSuffix(fileName, ext)

	if strings.HasSuffix(tableName, ".gz") {
		tableName = strings.TrimSuffix(tableName, ".gz")
	}

	tableName = d.sanitizeTableName(tableName)

	if tableName == "" {
		return DefaultSchemaTableName
	}

	return tableName
}

func (d *CSVSchemaDetector) sanitizeTableName(name string) string {
	reg := regexp.MustCompile(`[^a-zA-Z0-9_]`)
	sanitized := reg.ReplaceAllString(name, "_")

	reg = regexp.MustCompile(`^[^a-zA-Z_]`)
	if reg.MatchString(sanitized) {
		sanitized = "_" + sanitized
	}

	reg = regexp.MustCompile(`_{2,}`)
	sanitized = reg.ReplaceAllString(sanitized, "_")

	return strings.Trim(sanitized, "_")
}

func (d *CSVSchemaDetector) isBool(value string) bool {
	lower := strings.ToLower(value)
	return lower == "true" || lower == "false" ||
		lower == "yes" || lower == "no" ||
		lower == "1" || lower == "0" ||
		lower == "t" || lower == "f"
}

func (d *CSVSchemaDetector) isInteger(value string) bool {
	_, err := strconv.ParseInt(value, 10, 64)
	return err == nil
}

func (d *CSVSchemaDetector) isFloat(value string) bool {
	_, err := strconv.ParseFloat(value, 64)
	return err == nil
}

func (d *CSVSchemaDetector) isDate(value string) bool {
	// Common time formats to try
	timeFormats := []string{
		constants.TimeFormatRFC3339,
		constants.TimeFormatDateTime,
		constants.TimeFormatISO8601,
		constants.TimeFormatDate,
		constants.TimeFormatTime,
	}

	for _, format := range timeFormats {
		if _, err := time.Parse(format, value); err == nil {
			return true
		}
	}

	return false
}

func (d *CSVSchemaDetector) isTimestamp(value string) bool {
	// Common time formats to try
	timeFormats := []string{
		constants.TimeFormatRFC3339,
		constants.TimeFormatDateTime,
		constants.TimeFormatISO8601,
		constants.TimeFormatDate,
		constants.TimeFormatTime,
	}

	for _, format := range timeFormats {
		if _, err := time.Parse(format, value); err == nil {
			return true
		}
	}

	return false
}

func (d *CSVSchemaDetector) isUUID(value string) bool {
	uuidRegex := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	return uuidRegex.MatchString(strings.ToLower(value))
}
