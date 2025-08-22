package csv

import (
	"context"
	"fmt"
	"time"

	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	ErrorConfigRequired = "csv config is required"
	ErrorFileRequired   = "file path is required"
)

type CSVConnector struct {
	config *CSVConfig
	client *CSVClient
}

type CSVConfig struct {
	FilePath       string `json:"file_path" yaml:"file_path"`
	Delimiter      string `json:"delimiter" yaml:"delimiter"`
	HasHeader      bool   `json:"has_header" yaml:"has_header"`
	Encoding       string `json:"encoding" yaml:"encoding"`
	BatchSize      int    `json:"batch_size" yaml:"batch_size"`
	SkipEmptyRows  bool   `json:"skip_empty_rows" yaml:"skip_empty_rows"`
	QuoteCharacter string `json:"quote_character" yaml:"quote_character"`
}

func NewCSVConnector(config map[string]interface{}) (*CSVConnector, error) {
	if config == nil {
		return nil, fmt.Errorf(ErrorConfigRequired)
	}

	csvConfig := &CSVConfig{
		Delimiter:      ",",
		HasHeader:      true,
		Encoding:       "utf-8",
		BatchSize:      constants.DefaultBatchSize,
		SkipEmptyRows:  true,
		QuoteCharacter: `"`,
	}

	// Parse config map
	if filePath, exists := config[constants.ConfigKeyFilePath]; exists {
		if path, ok := filePath.(string); ok {
			csvConfig.FilePath = path
		}
	}
	if delimiter, exists := config[constants.ConfigKeyDelimiter]; exists {
		if delim, ok := delimiter.(string); ok {
			csvConfig.Delimiter = delim
		}
	}
	if hasHeader, exists := config[constants.ConfigKeyHasHeader]; exists {
		if header, ok := hasHeader.(bool); ok {
			csvConfig.HasHeader = header
		}
	}
	if encoding, exists := config[constants.ConfigKeyEncoding]; exists {
		if enc, ok := encoding.(string); ok {
			csvConfig.Encoding = enc
		}
	}
	if batchSize, exists := config[constants.ConfigKeyBatchSize]; exists {
		if size, ok := batchSize.(int); ok {
			csvConfig.BatchSize = size
		}
	}
	if skipEmpty, exists := config[constants.ConfigKeySkipEmptyRows]; exists {
		if skip, ok := skipEmpty.(bool); ok {
			csvConfig.SkipEmptyRows = skip
		}
	}
	if quoteChar, exists := config[constants.ConfigKeyQuoteCharacter]; exists {
		if quote, ok := quoteChar.(string); ok {
			csvConfig.QuoteCharacter = quote
		}
	}

	if csvConfig.FilePath == "" {
		return nil, fmt.Errorf(ErrorFileRequired)
	}

	client, err := NewCSVClient(csvConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create CSV client: %w", err)
	}

	return &CSVConnector{
		config: csvConfig,
		client: client,
	}, nil
}

// Connector interface implementation
func (c *CSVConnector) Connect(ctx context.Context) error {
	return c.client.TestConnection(ctx)
}

func (c *CSVConnector) Disconnect() error {
	return c.client.Close()
}

func (c *CSVConnector) ValidateConfig() error {
	if c.config.FilePath == "" {
		return fmt.Errorf("file_path is required")
	}
	return nil
}

func (c *CSVConnector) TestConnectivity(ctx context.Context) error {
	return c.client.TestConnection(ctx)
}

func (c *CSVConnector) GetConnectorType() string {
	return "csv"
}

func (c *CSVConnector) IsConnected() bool {
	return c.client != nil
}

func (c *CSVConnector) DetectSchema(ctx context.Context) (*types.Schema, error) {
	return c.client.DetectSchema(ctx)
}

func (c *CSVConnector) GeneratePartitions(ctx context.Context, spec *types.PartitionSpec) ([]*types.Partition, error) {
	// For CSV, we'll partition by file chunks
	totalRows, err := c.client.EstimateRowCount(ctx)
	if err != nil {
		return nil, err
	}

	partitionSize := spec.Size
	if partitionSize <= 0 {
		partitionSize = constants.DefaultPartitionSize // Default partition size
	}

	numPartitions := int(totalRows / partitionSize)
	if totalRows%partitionSize > 0 {
		numPartitions++
	}

	var partitions []*types.Partition
	for i := 0; i < numPartitions; i++ {
		startValue := int64(i) * partitionSize
		endValue := int64(i+1) * partitionSize

		if i == numPartitions-1 && totalRows%partitionSize > 0 {
			endValue = totalRows
		}

		partition := &types.Partition{
			ID:            fmt.Sprintf("csv_partition_%d", i),
			Name:          fmt.Sprintf("CSV Partition %d", i),
			Type:          types.PartitionTypeRange,
			StartValue:    startValue,
			EndValue:      endValue,
			EstimatedRows: endValue - startValue,
			Status:        types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partition_size":   partitionSize,
				"total_partitions": numPartitions,
				"file_path":        c.config.FilePath,
			},
			CreatedAt: time.Now(),
		}

		partitions = append(partitions, partition)
	}

	return partitions, nil
}

func (c *CSVConnector) GetOptimalPartitionSize(ctx context.Context) (int64, error) {
	// Use the CSV partitioner to get optimal partition size
	partitioner := NewCSVPartitioner()
	return partitioner.GetOptimalPartitionSize(ctx, c.config.FilePath)
}

// SourceConnector implementation
func (c *CSVConnector) ReadBatch(ctx context.Context, partition *types.Partition, batchSize int) (*types.Batch, error) {
	if batchSize <= 0 {
		batchSize = c.config.BatchSize
	}

	records, err := c.client.ReadBatch(ctx, partition, batchSize)
	if err != nil {
		return nil, fmt.Errorf("failed to read CSV batch: %w", err)
	}

	batch := &types.Batch{
		ID:        fmt.Sprintf("csv_batch_%d", time.Now().UnixNano()),
		StageID:   "csv-source",
		Size:      len(records),
		Records:   records,
		CreatedAt: time.Now(),
	}

	if partition != nil {
		batch.PartitionID = partition.ID
	}

	return batch, nil
}

func (c *CSVConnector) GetReadSchema(ctx context.Context) (*types.Schema, error) {
	return c.DetectSchema(ctx)
}

func (c *CSVConnector) EstimateRowCount(ctx context.Context) (int64, error) {
	return c.client.EstimateRowCount(ctx)
}

// Offset management methods
func (c *CSVConnector) SetOffset(offsetKey string, offsetValue interface{}) error {
	// CSV connector doesn't support offsets in the traditional sense
	// but we can store the last processed row number
	return nil
}

func (c *CSVConnector) GetOffset(offsetKey string) (interface{}, error) {
	// CSV connector doesn't support offsets in the traditional sense
	// but we can return the last processed row number
	return int64(0), nil
}

func (c *CSVConnector) ResetOffset(offsetKey string) error {
	// CSV connector doesn't support offsets in the traditional sense
	return nil
}

// SinkConnector implementation
func (c *CSVConnector) WriteBatch(ctx context.Context, batch *types.Batch) error {
	if batch == nil || len(batch.Records) == 0 {
		return nil
	}

	return c.client.WriteBatch(ctx, batch)
}

func (c *CSVConnector) PrepareTarget(ctx context.Context, schema *types.Schema) error {
	// For CSV, prepare target means creating the file and writing headers
	return c.client.PrepareTarget(ctx, schema)
}

func (c *CSVConnector) GetWriteSchema(ctx context.Context) (*types.Schema, error) {
	return c.DetectSchema(ctx)
}

// Ensure CSVConnector implements the required interfaces
var _ connectors.SourceConnector = (*CSVConnector)(nil)
var _ connectors.SinkConnector = (*CSVConnector)(nil)
