package bigquery

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	ErrorConfigRequired = "bigquery config is required"
)

type BigQueryConnector struct {
	client *BigQueryClient
	config *BigQueryConfig
}

func NewBigQueryConnector(config map[string]interface{}) (*BigQueryConnector, error) {
	if config == nil {
		return nil, fmt.Errorf(ErrorConfigRequired)
	}

	// Convert config map to BigQueryConfig struct
	bqConfig := &BigQueryConfig{}

	if projectID, ok := config[constants.ConfigKeyProjectID].(string); ok {
		bqConfig.ProjectID = projectID
	}

	if dataset, ok := config[constants.ConfigKeyDataset].(string); ok {
		bqConfig.Dataset = dataset
	}

	if table, ok := config[constants.ConfigKeyTable].(string); ok {
		bqConfig.Table = table
	}

	if location, ok := config[constants.ConfigKeyLocation].(string); ok {
		bqConfig.Location = location
	}

	if credentialsPath, ok := config[constants.ConfigKeyCredentialsPath].(string); ok {
		bqConfig.CredentialsPath = credentialsPath
	}

	if writeDisposition, ok := config[constants.ConfigKeyWriteDisposition].(string); ok {
		bqConfig.WriteDisposition = writeDisposition
	}

	if createDisposition, ok := config[constants.ConfigKeyCreateDisposition].(string); ok {
		bqConfig.CreateDisposition = createDisposition
	}

	client, err := NewBigQueryClient(bqConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create bigquery client: %w", err)
	}

	return &BigQueryConnector{
		client: client,
		config: bqConfig,
	}, nil
}

// SourceConnector implementation
func (c *BigQueryConnector) ReadBatch(ctx context.Context, partition *types.Partition, batchSize int) (*types.Batch, error) {
	if c.client == nil {
		return nil, fmt.Errorf(ErrorClientRequired)
	}

	// Build query based on partition
	query := fmt.Sprintf("SELECT * FROM `%s.%s.%s`",
		c.config.ProjectID, c.config.Dataset, c.config.Table)

	if partition != nil && partition.Condition != "" {
		query += " WHERE " + partition.Condition
	}

	// Use batch size for limit
	query += fmt.Sprintf(" LIMIT %d", batchSize)

	it, err := c.client.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to execute query: %w", err)
	}

	var records []map[string]interface{}
	for {
		var row map[string]interface{}
		err := it.Next(&row)
		if err != nil {
			break
		}

		records = append(records, row)
		if len(records) >= batchSize {
			break
		}
	}

	batch := &types.Batch{
		ID:        fmt.Sprintf("bigquery_batch_%d", time.Now().UnixNano()),
		StageID:   "bigquery-source",
		Size:      len(records),
		Records:   records,
		CreatedAt: time.Now(),
	}

	return batch, nil
}

func (c *BigQueryConnector) GeneratePartitions(ctx context.Context, spec *types.PartitionSpec) ([]*types.Partition, error) {
	if c.client == nil {
		return nil, fmt.Errorf(ErrorClientRequired)
	}

	// Implement sophisticated partitioning strategies based on data characteristics
	totalRows, err := c.client.EstimateRowCount(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to estimate row count: %w", err)
	}

	// Determine the optimal partitioning strategy
	strategy := c.determineOptimalStrategy(ctx, spec, totalRows)

	switch strategy {
	case "range":
		return c.generateRangePartitions(spec, totalRows)
	case "hash":
		return c.generateHashPartitions(spec, totalRows)
	case "time":
		return c.generateTimePartitions(spec, totalRows)
	case "adaptive":
		return c.generateAdaptivePartitions(ctx, spec, totalRows)
	default:
		return c.generateDefaultPartitions(spec, totalRows)
	}
}

// determineOptimalStrategy determines the optimal partitioning strategy based on data characteristics
//
// Params:
// - ctx: the context for the operation
// - spec: the partition specification
// - totalRows: the total number of rows
//
// Return:
// - string: the optimal strategy name
func (c *BigQueryConnector) determineOptimalStrategy(ctx context.Context, spec *types.PartitionSpec, totalRows int64) string {
	// If a specific strategy is requested, use it
	if spec.Type != "" {
		return string(spec.Type)
	}

	// Analyze data characteristics to determine optimal strategy
	if spec.Column != "" {
		// Check if the column is a time-based column
		if c.isTimeColumn(ctx, spec.Column) {
			return "time"
		}

		// Check if the column has good distribution for hash partitioning
		if c.hasGoodDistribution(ctx, spec.Column) {
			return "hash"
		}
	}

	// For large datasets, use adaptive partitioning
	if totalRows > constants.DefaultEstimatedRows {
		return "adaptive"
	}

	// Default to range partitioning
	return "range"
}

// isTimeColumn checks if a column is time-based
//
// Params:
// - ctx: the context for the operation
// - columnName: the column name to check
//
// Return:
// - bool: true if the column is time-based
func (c *BigQueryConnector) isTimeColumn(ctx context.Context, columnName string) bool {
	// Get schema information
	schema, err := c.GetSchema(ctx)
	if err != nil {
		return false
	}

	// Check if the column exists and is time-based
	for _, col := range schema.Columns {
		if col.Name == columnName {
			switch col.StandardType {
			case types.DataTypeDate, types.DataTypeTime, types.DataTypeTimestamp:
				return true
			default:
				// Check if the data type string contains time-related keywords
				dataType := strings.ToLower(col.DataType)
				return strings.Contains(dataType, "date") ||
					strings.Contains(dataType, "time") ||
					strings.Contains(dataType, "timestamp")
			}
		}
	}

	return false
}

// hasGoodDistribution checks if a column has good distribution for hash partitioning
//
// Params:
// - ctx: the context for the operation
// - columnName: the column name to check
//
// Return:
// - bool: true if the column has good distribution
func (c *BigQueryConnector) hasGoodDistribution(ctx context.Context, columnName string) bool {
	// This is a simplified check - in a real implementation, you would analyze
	// the actual data distribution using BigQuery's statistics
	// For now, we'll assume columns with high cardinality have good distribution

	// Get schema information
	schema, err := c.GetSchema(ctx)
	if err != nil {
		return false
	}

	// Check if the column exists and has good characteristics for hash partitioning
	for _, col := range schema.Columns {
		if col.Name == columnName {
			// Numeric and string types typically have good distribution
			switch col.StandardType {
			case types.DataTypeInt8, types.DataTypeInt16, types.DataTypeInt32, types.DataTypeInt64,
				types.DataTypeUint8, types.DataTypeUint16, types.DataTypeUint32, types.DataTypeUint64,
				types.DataTypeFloat32, types.DataTypeFloat64, types.DataTypeString, types.DataTypeText:
				return true
			default:
				return false
			}
		}
	}

	return false
}

// generateRangePartitions generates range-based partitions
//
// Params:
// - spec: the partition specification
// - totalRows: the total number of rows
//
// Return:
// - []*types.Partition: the generated partitions
// - error: any error that occurred during generation
func (c *BigQueryConnector) generateRangePartitions(spec *types.PartitionSpec, totalRows int64) ([]*types.Partition, error) {
	var partitions []*types.Partition
	partitionSize := spec.Size
	if partitionSize <= 0 {
		partitionSize = constants.DefaultPartitionSize
	}

	numPartitions := int(totalRows / partitionSize)
	if totalRows%partitionSize > 0 {
		numPartitions++
	}

	for i := 0; i < numPartitions; i++ {
		startValue := int64(i) * partitionSize
		endValue := int64(i+1) * partitionSize

		// Adjust end value for last partition
		if i == numPartitions-1 && totalRows%partitionSize > 0 {
			endValue = totalRows
		}

		partition := &types.Partition{
			ID:            fmt.Sprintf("bigquery_range_partition_%d", i),
			Name:          fmt.Sprintf("Range Partition %d", i),
			Type:          types.PartitionTypeRange,
			StartValue:    startValue,
			EndValue:      endValue,
			EstimatedRows: endValue - startValue,
			Status:        types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partition_size":   partitionSize,
				"total_partitions": numPartitions,
				"strategy":         "range",
			},
			CreatedAt: time.Now(),
		}

		partitions = append(partitions, partition)
	}

	return partitions, nil
}

// generateHashPartitions generates hash-based partitions
//
// Params:
// - spec: the partition specification
// - totalRows: the total number of rows
//
// Return:
// - []*types.Partition: the generated partitions
// - error: any error that occurred during generation
func (c *BigQueryConnector) generateHashPartitions(spec *types.PartitionSpec, totalRows int64) ([]*types.Partition, error) {
	var partitions []*types.Partition
	partitionSize := spec.Size
	if partitionSize <= 0 {
		partitionSize = constants.DefaultPartitionSize
	}

	numPartitions := int(totalRows / partitionSize)
	if totalRows%partitionSize > 0 {
		numPartitions++
	}

	// Ensure we have a reasonable number of partitions
	if numPartitions < 2 {
		numPartitions = 2
	}

	for i := 0; i < numPartitions; i++ {
		partition := &types.Partition{
			ID:            fmt.Sprintf("bigquery_hash_partition_%d", i),
			Name:          fmt.Sprintf("Hash Partition %d", i),
			Type:          types.PartitionTypeHash,
			StartValue:    int64(i),
			EndValue:      int64(i + 1),
			EstimatedRows: totalRows / int64(numPartitions),
			Status:        types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partition_size":   partitionSize,
				"total_partitions": numPartitions,
				"strategy":         "hash",
				"hash_modulo":      numPartitions,
			},
			CreatedAt: time.Now(),
		}

		partitions = append(partitions, partition)
	}

	return partitions, nil
}

// generateTimePartitions generates time-based partitions
//
// Params:
// - spec: the partition specification
// - totalRows: the total number of rows
//
// Return:
// - []*types.Partition: the generated partitions
// - error: any error that occurred during generation
func (c *BigQueryConnector) generateTimePartitions(spec *types.PartitionSpec, totalRows int64) ([]*types.Partition, error) {
	var partitions []*types.Partition

	// Default to daily partitions
	partitionInterval := spec.TimeWindow
	if partitionInterval == "" {
		partitionInterval = "24h"
	}

	// Calculate number of partitions based on time range
	// For now, we'll create a reasonable number of partitions
	numPartitions := int(totalRows / constants.DefaultPartitionSize)
	if numPartitions < 10 {
		numPartitions = 10
	}
	if numPartitions > 100 {
		numPartitions = 100
	}

	// Create time-based partitions
	now := time.Now()
	for i := 0; i < numPartitions; i++ {
		// Calculate time range for this partition
		startTime := now.AddDate(0, 0, -numPartitions+i)
		endTime := now.AddDate(0, 0, -numPartitions+i+1)

		partition := &types.Partition{
			ID:            fmt.Sprintf("bigquery_time_partition_%d", i),
			Name:          fmt.Sprintf("Time Partition %d", i),
			Type:          types.PartitionTypeTimestamp,
			StartValue:    startTime.Unix(),
			EndValue:      endTime.Unix(),
			EstimatedRows: totalRows / int64(numPartitions),
			Status:        types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"start_time":       startTime.Format(constants.TimeFormatRFC3339),
				"end_time":         endTime.Format(constants.TimeFormatRFC3339),
				"total_partitions": numPartitions,
				"strategy":         "time",
				"interval":         partitionInterval,
			},
			CreatedAt: time.Now(),
		}

		partitions = append(partitions, partition)
	}

	return partitions, nil
}

// generateAdaptivePartitions generates adaptive partitions based on data distribution
//
// Params:
// - ctx: the context for the operation
// - spec: the partition specification
// - totalRows: the total number of rows
//
// Return:
// - []*types.Partition: the generated partitions
// - error: any error that occurred during generation
func (c *BigQueryConnector) generateAdaptivePartitions(ctx context.Context, spec *types.PartitionSpec, totalRows int64) ([]*types.Partition, error) {
	var partitions []*types.Partition

	// Analyze data distribution to determine optimal partition sizes
	distribution := c.analyzeDataDistribution(ctx, spec.Column)

	// Calculate optimal partition count based on data characteristics
	optimalPartitionCount := c.calculateOptimalPartitionCount(totalRows, distribution)

	// Generate partitions with varying sizes based on distribution
	for i := 0; i < optimalPartitionCount; i++ {
		// Calculate partition size based on distribution
		partitionSize := c.calculatePartitionSize(totalRows, optimalPartitionCount, i, distribution)

		startValue := int64(i) * partitionSize
		endValue := int64(i+1) * partitionSize

		// Adjust end value for last partition
		if i == optimalPartitionCount-1 {
			endValue = totalRows
		}

		partition := &types.Partition{
			ID:            fmt.Sprintf("bigquery_adaptive_partition_%d", i),
			Name:          fmt.Sprintf("Adaptive Partition %d", i),
			Type:          types.PartitionTypeRange,
			StartValue:    startValue,
			EndValue:      endValue,
			EstimatedRows: endValue - startValue,
			Status:        types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partition_size":   partitionSize,
				"total_partitions": optimalPartitionCount,
				"strategy":         "adaptive",
				"distribution":     distribution,
			},
			CreatedAt: time.Now(),
		}

		partitions = append(partitions, partition)
	}

	return partitions, nil
}

// generateDefaultPartitions generates default partitions using LIMIT/OFFSET
//
// Params:
// - spec: the partition specification
// - totalRows: the total number of rows
//
// Return:
// - []*types.Partition: the generated partitions
// - error: any error that occurred during generation
func (c *BigQueryConnector) generateDefaultPartitions(spec *types.PartitionSpec, totalRows int64) ([]*types.Partition, error) {
	var partitions []*types.Partition
	partitionSize := spec.Size
	if partitionSize <= 0 {
		partitionSize = constants.DefaultPartitionSize
	}

	numPartitions := int(totalRows / partitionSize)
	if totalRows%partitionSize > 0 {
		numPartitions++
	}

	for i := 0; i < numPartitions; i++ {
		startValue := int64(i) * partitionSize
		endValue := int64(i+1) * partitionSize

		// Adjust end value for last partition
		if i == numPartitions-1 && totalRows%partitionSize > 0 {
			endValue = totalRows
		}

		partition := &types.Partition{
			ID:            fmt.Sprintf("bigquery_default_partition_%d", i),
			Name:          fmt.Sprintf("Default Partition %d", i),
			Type:          types.PartitionTypeRange,
			StartValue:    startValue,
			EndValue:      endValue,
			EstimatedRows: endValue - startValue,
			Status:        types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partition_size":   partitionSize,
				"total_partitions": numPartitions,
				"strategy":         "default",
			},
			CreatedAt: time.Now(),
		}

		partitions = append(partitions, partition)
	}

	return partitions, nil
}

// analyzeDataDistribution analyzes the distribution of data in a column
//
// Params:
// - ctx: the context for the operation
// - columnName: the column name to analyze
//
// Return:
// - string: the distribution type (uniform, skewed, etc.)
func (c *BigQueryConnector) analyzeDataDistribution(ctx context.Context, columnName string) string {
	// This is a simplified analysis - in a real implementation, you would
	// query BigQuery to analyze the actual data distribution
	// For now, we'll return a default distribution type

	if columnName == "" {
		return "uniform"
	}

	// Check if it's a time column
	if c.isTimeColumn(ctx, columnName) {
		return "time_series"
	}

	// Check if it has good distribution
	if c.hasGoodDistribution(ctx, columnName) {
		return "uniform"
	}

	return "skewed"
}

// calculateOptimalPartitionCount calculates the optimal number of partitions
//
// Params:
// - totalRows: the total number of rows
// - distribution: the data distribution type
//
// Return:
// - int: the optimal partition count
func (c *BigQueryConnector) calculateOptimalPartitionCount(totalRows int64, distribution string) int {
	// Base calculation on square root of total rows
	baseCount := int(math.Sqrt(float64(totalRows)))

	// Adjust based on distribution
	switch distribution {
	case "uniform":
		return baseCount
	case "skewed":
		return baseCount * 2 // More partitions for skewed data
	case "time_series":
		return baseCount / 2 // Fewer partitions for time series
	default:
		return baseCount
	}
}

// calculatePartitionSize calculates the size of a specific partition
//
// Params:
// - totalRows: the total number of rows
// - partitionCount: the total number of partitions
// - partitionIndex: the index of the current partition
// - distribution: the data distribution type
//
// Return:
// - int64: the partition size
func (c *BigQueryConnector) calculatePartitionSize(totalRows int64, partitionCount, partitionIndex int, distribution string) int64 {
	baseSize := totalRows / int64(partitionCount)

	switch distribution {
	case "skewed":
		// For skewed data, make partitions smaller in the middle
		if partitionIndex < partitionCount/4 || partitionIndex >= 3*partitionCount/4 {
			return baseSize * 2
		}
		return baseSize / 2
	case "time_series":
		// For time series, recent partitions might be smaller
		if partitionIndex == partitionCount-1 {
			return baseSize / 2
		}
		return baseSize
	default:
		return baseSize
	}
}

func (c *BigQueryConnector) EstimateRowCount(ctx context.Context) (int64, error) {
	if c.client == nil {
		return 0, fmt.Errorf(ErrorClientRequired)
	}

	return c.client.EstimateRowCount(ctx)
}

// Offset management methods
func (c *BigQueryConnector) SetOffset(offsetKey string, offsetValue interface{}) error {
	// BigQuery doesn't support traditional offsets like streaming systems
	// We can store offsets in a separate table or use the client's offset management
	return c.client.SetOffset(offsetKey, offsetValue)
}

func (c *BigQueryConnector) GetOffset(offsetKey string) (interface{}, error) {
	// BigQuery doesn't support traditional offsets like streaming systems
	// We can retrieve offsets from a separate table or use the client's offset management
	return c.client.GetOffset(offsetKey)
}

func (c *BigQueryConnector) ResetOffset(offsetKey string) error {
	// BigQuery doesn't support traditional offsets like streaming systems
	// We can reset offsets in a separate table or use the client's offset management
	return c.client.ResetOffset(offsetKey)
}

func (c *BigQueryConnector) GetSchema(ctx context.Context) (*types.Schema, error) {
	if c.client == nil {
		return nil, fmt.Errorf("bigquery client is required")
	}

	bqSchema, err := c.client.GetTableSchema(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get table schema: %w", err)
	}

	// Convert BigQuery schema to our schema format
	schema := &types.Schema{
		Columns: make([]*types.Column, 0, len(*bqSchema)),
	}

	for i, field := range *bqSchema {
		schemaColumn := &types.Column{
			Name:         field.Name,
			DataType:     string(field.Type),
			StandardType: types.DataType(string(field.Type)),
			Nullable:     !field.Required,
			Position:     i,
		}
		schema.Columns = append(schema.Columns, schemaColumn)
	}

	return schema, nil
}

func (c *BigQueryConnector) TestConnection(ctx context.Context) error {
	if c.client == nil {
		return fmt.Errorf(ErrorClientRequired)
	}

	return c.client.TestConnection(ctx)
}

// SinkConnector implementation
func (c *BigQueryConnector) WriteBatch(ctx context.Context, batch *types.Batch) error {
	if c.client == nil {
		return fmt.Errorf(ErrorClientRequired)
	}

	if batch == nil || len(batch.Records) == 0 {
		return nil
	}

	// Convert batch records to rows
	var rows []map[string]interface{}
	for _, record := range batch.Records {
		rows = append(rows, record)
	}

	return c.client.InsertRows(ctx, rows)
}

func (c *BigQueryConnector) PrepareTarget(ctx context.Context, schema *types.Schema) error {
	if c.client == nil {
		return fmt.Errorf("bigquery client is required")
	}

	// Convert our schema to BigQuery schema
	bqSchema := make([]*bigquery.FieldSchema, 0, len(schema.Columns))

	for _, column := range schema.Columns {
		bqField := &bigquery.FieldSchema{
			Name:     column.Name,
			Type:     bigquery.FieldType(column.DataType),
			Required: !column.Nullable,
		}
		bqSchema = append(bqSchema, bqField)
	}

	// Create table if it doesn't exist
	bqSchemaType := bigquery.Schema(bqSchema)
	err := c.client.CreateTable(ctx, &bqSchemaType)
	if err != nil {
		return fmt.Errorf("failed to prepare target table: %w", err)
	}

	return nil
}

func (c *BigQueryConnector) Flush(ctx context.Context) error {
	// BigQuery doesn't require explicit flushing
	return nil
}

func (c *BigQueryConnector) Close() error {
	if c.client != nil {
		return c.client.Close()
	}
	return nil
}

// Connector interface implementation
func (c *BigQueryConnector) Connect(ctx context.Context) error {
	return c.client.TestConnection(ctx)
}

func (c *BigQueryConnector) Disconnect() error {
	return c.Close()
}

func (c *BigQueryConnector) ValidateConfig() error {
	if c.config.ProjectID == "" {
		return fmt.Errorf("project_id is required")
	}
	if c.config.Dataset == "" {
		return fmt.Errorf("dataset is required")
	}
	if c.config.Table == "" {
		return fmt.Errorf("table is required")
	}
	return nil
}

func (c *BigQueryConnector) TestConnectivity(ctx context.Context) error {
	return c.client.TestConnection(ctx)
}

func (c *BigQueryConnector) GetConnectorType() string {
	return "bigquery"
}

func (c *BigQueryConnector) IsConnected() bool {
	return c.client != nil
}

func (c *BigQueryConnector) DetectSchema(ctx context.Context) (*types.Schema, error) {
	return c.GetSchema(ctx)
}

func (c *BigQueryConnector) GetOptimalPartitionSize(ctx context.Context) (int64, error) {
	// BigQuery optimal partition size is typically 50k-100k rows
	return constants.DefaultPartitionSize, nil
}

func (c *BigQueryConnector) GetReadSchema(ctx context.Context) (*types.Schema, error) {
	return c.GetSchema(ctx)
}

func (c *BigQueryConnector) GetWriteSchema(ctx context.Context) (*types.Schema, error) {
	return c.GetSchema(ctx)
}

// Ensure BigQueryConnector implements the required interfaces
var _ connectors.SourceConnector = (*BigQueryConnector)(nil)
var _ connectors.SinkConnector = (*BigQueryConnector)(nil)
