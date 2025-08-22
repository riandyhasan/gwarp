package csv

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

type CSVClient struct {
	config *CSVConfig
	file   *os.File
	reader *csv.Reader
	writer *csv.Writer
}

func NewCSVClient(config *CSVConfig) (*CSVClient, error) {
	if config == nil {
		return nil, fmt.Errorf("csv config is required")
	}

	if config.FilePath == "" {
		return nil, fmt.Errorf("file path is required")
	}

	return &CSVClient{
		config: config,
	}, nil
}

func (c *CSVClient) Close() error {
	var errs []error

	if c.file != nil {
		if err := c.file.Close(); err != nil {
			errs = append(errs, fmt.Errorf("failed to close file: %w", err))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors closing CSV client: %v", errs)
	}

	return nil
}

func (c *CSVClient) TestConnection(ctx context.Context) error {
	// Check if file exists for reading
	if _, err := os.Stat(c.config.FilePath); os.IsNotExist(err) {
		// For write operations, check if directory exists
		dir := filepath.Dir(c.config.FilePath)
		if _, err := os.Stat(dir); os.IsNotExist(err) {
			return fmt.Errorf("directory does not exist: %s", dir)
		}
		return nil
	}

	// For read operations, try to open and read first line
	file, err := os.Open(c.config.FilePath)
	if err != nil {
		return fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	reader.Comma = rune(c.config.Delimiter[0])

	// Try to read first line
	_, err = reader.Read()
	if err != nil && err != io.EOF {
		return fmt.Errorf("failed to read CSV file: %w", err)
	}

	return nil
}

func (c *CSVClient) DetectSchema(ctx context.Context) (*types.Schema, error) {
	file, err := os.Open(c.config.FilePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	reader.Comma = rune(c.config.Delimiter[0])

	// Read header row
	headers, err := reader.Read()
	if err != nil {
		return nil, fmt.Errorf("failed to read header: %w", err)
	}

	// Read a few sample rows to detect data types
	var sampleRows [][]string
	for i := 0; i < 10; i++ {
		row, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			continue
		}
		sampleRows = append(sampleRows, row)
	}

	// Detect column types
	columns := make([]*types.Column, len(headers))
	for i, header := range headers {
		column := &types.Column{
			Name:         strings.TrimSpace(header),
			Position:     i,
			StandardType: types.DataTypeString, // Default to string
			Nullable:     true,
		}

		// Try to detect type from sample data
		if len(sampleRows) > 0 {
			column.StandardType = c.detectColumnType(sampleRows, i)
		}

		columns[i] = column
	}

	return &types.Schema{
		TableName: filepath.Base(c.config.FilePath),
		Columns:   columns,
		CreatedAt: time.Now(),
	}, nil
}

func (c *CSVClient) detectColumnType(sampleRows [][]string, columnIndex int) types.DataType {
	if len(sampleRows) == 0 {
		return types.DataTypeString
	}

	// Check if all values are numeric
	allNumeric := true
	allInteger := true
	hasDecimal := false

	for _, row := range sampleRows {
		if columnIndex >= len(row) {
			continue
		}

		value := strings.TrimSpace(row[columnIndex])
		if value == "" {
			continue
		}

		// Try to parse as integer
		if _, err := strconv.ParseInt(value, 10, 64); err != nil {
			// Try to parse as float
			if _, err := strconv.ParseFloat(value, 64); err != nil {
				allNumeric = false
				break
			} else {
				allInteger = false
				hasDecimal = true
			}
		}
	}

	if allNumeric {
		if allInteger && !hasDecimal {
			return types.DataTypeInt64
		}
		return types.DataTypeFloat64
	}

	// Check if all values are boolean
	allBoolean := true
	for _, row := range sampleRows {
		if columnIndex >= len(row) {
			continue
		}

		value := strings.ToLower(strings.TrimSpace(row[columnIndex]))
		if value != "" && value != "true" && value != "false" && value != "1" && value != "0" {
			allBoolean = false
			break
		}
	}

	if allBoolean {
		return types.DataTypeBool
	}

	// Check if all values look like dates
	allDate := true
	for _, row := range sampleRows {
		if columnIndex >= len(row) {
			continue
		}

		value := strings.TrimSpace(row[columnIndex])
		if value == "" {
			continue
		}

		// Try common date formats
		timeFormats := []string{
			constants.TimeFormatRFC3339,
			constants.TimeFormatDateTime,
			constants.TimeFormatISO8601,
			constants.TimeFormatDate,
			constants.TimeFormatTime,
		}

		parsed := false
		for _, format := range timeFormats {
			if _, err := time.Parse(format, value); err == nil {
				parsed = true
				break
			}
		}

		if !parsed {
			allDate = false
			break
		}
	}

	if allDate {
		return types.DataTypeTimestamp
	}

	return types.DataTypeString
}

func (c *CSVClient) EstimateRowCount(ctx context.Context) (int64, error) {
	file, err := os.Open(c.config.FilePath)
	if err != nil {
		return 0, fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	reader.Comma = rune(c.config.Delimiter[0])

	var count int64
	for {
		_, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			continue
		}
		count++
	}

	// Subtract header row if present
	if c.config.HasHeader {
		count--
	}

	return count, nil
}

func (c *CSVClient) ReadBatch(ctx context.Context, partition *types.Partition, batchSize int) ([]map[string]interface{}, error) {
	file, err := os.Open(c.config.FilePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	reader.Comma = rune(c.config.Delimiter[0])

	// Skip header if present
	if c.config.HasHeader {
		_, err := reader.Read()
		if err != nil {
			return nil, fmt.Errorf("failed to read header: %w", err)
		}
	}

	// Skip to partition start if specified
	if partition != nil && partition.StartValue != nil {
		if startPos, ok := partition.StartValue.(int64); ok {
			// Skip rows to reach partition start
			for i := int64(0); i < startPos; i++ {
				_, err := reader.Read()
				if err == io.EOF {
					break
				}
				if err != nil {
					continue
				}
			}
		}
	}

	var records []map[string]interface{}
	var headers []string

	// Get headers from first row if not already set
	if c.config.HasHeader {
		headerRow, err := reader.Read()
		if err != nil {
			return nil, fmt.Errorf("failed to read header: %w", err)
		}
		headers = make([]string, len(headerRow))
		for j, cell := range headerRow {
			headers[j] = strings.TrimSpace(cell)
		}
	} else {
		// If no header, use column indices as headers
		firstRow, err := reader.Read()
		if err != nil {
			return nil, fmt.Errorf("failed to read first row: %w", err)
		}
		headers = make([]string, len(firstRow))
		for j := range firstRow {
			headers[j] = fmt.Sprintf("column_%d", j+1)
		}
		// Convert first row to record
		record := make(map[string]interface{})
		for j, cell := range firstRow {
			record[headers[j]] = strings.TrimSpace(cell)
		}
		records = append(records, record)
	}

	// Read remaining batch
	for i := 0; i < batchSize-1; i++ { // -1 because we already read one row
		row, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			if c.config.SkipEmptyRows {
				continue
			}
			return nil, fmt.Errorf("failed to read row: %w", err)
		}

		// Skip empty rows if configured
		if c.config.SkipEmptyRows {
			empty := true
			for _, cell := range row {
				if strings.TrimSpace(cell) != "" {
					empty = false
					break
				}
			}
			if empty {
				continue
			}
		}

		// Convert row to map
		record := make(map[string]interface{})
		for j, cell := range row {
			if j < len(headers) {
				record[headers[j]] = strings.TrimSpace(cell)
			}
		}

		records = append(records, record)
	}

	return records, nil
}

func (c *CSVClient) WriteBatch(ctx context.Context, batch *types.Batch) error {
	if batch == nil || len(batch.Records) == 0 {
		return nil
	}

	// Open file for writing (create if doesn't exist)
	file, err := os.OpenFile(c.config.FilePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, constants.DefaultFilePermission)
	if err != nil {
		return fmt.Errorf("failed to open file for writing: %w", err)
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	writer.Comma = rune(c.config.Delimiter[0])

	// Write headers if file is empty
	fileInfo, err := file.Stat()
	if err != nil {
		return fmt.Errorf("failed to get file info: %w", err)
	}

	if fileInfo.Size() == 0 && c.config.HasHeader {
		headers := c.extractHeaders(batch)
		if err := writer.Write(headers); err != nil {
			return fmt.Errorf("failed to write headers: %w", err)
		}
	}

	// Write records
	for _, record := range batch.Records {
		row := c.recordToRow(record)
		if err := writer.Write(row); err != nil {
			return fmt.Errorf("failed to write row: %w", err)
		}
	}

	writer.Flush()
	return writer.Error()
}

func (c *CSVClient) PrepareTarget(ctx context.Context, schema *types.Schema) error {
	// Create directory if it doesn't exist
	dir := filepath.Dir(c.config.FilePath)
	if err := os.MkdirAll(dir, constants.DefaultDirPermission); err != nil {
		return fmt.Errorf("failed to create directory: %w", err)
	}

	// Create empty file
	file, err := os.Create(c.config.FilePath)
	if err != nil {
		return fmt.Errorf("failed to create file: %w", err)
	}
	defer file.Close()

	// Write headers if schema is provided
	if schema != nil && len(schema.Columns) > 0 && c.config.HasHeader {
		writer := csv.NewWriter(file)
		writer.Comma = rune(c.config.Delimiter[0])

		headers := make([]string, len(schema.Columns))
		for i, column := range schema.Columns {
			headers[i] = column.Name
		}

		if err := writer.Write(headers); err != nil {
			return fmt.Errorf("failed to write headers: %w", err)
		}

		writer.Flush()
		return writer.Error()
	}

	return nil
}

func (c *CSVClient) extractHeaders(batch *types.Batch) []string {
	if len(batch.Records) == 0 {
		return []string{}
	}

	var headers []string
	for key := range batch.Records[0] {
		headers = append(headers, key)
	}

	return headers
}

func (c *CSVClient) recordToRow(record map[string]interface{}) []string {
	var row []string
	for _, value := range record {
		if value == nil {
			row = append(row, "")
		} else {
			row = append(row, fmt.Sprintf("%v", value))
		}
	}
	return row
}
