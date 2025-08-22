package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	QueryMinMaxValues = constants.QueryMinMaxTemplate
	QueryCountRows    = constants.QueryCountTemplate

	DefaultPartitionSizeRows = 50000
	DefaultPartitionSizeMB   = 100
	MinPartitionSize         = 1000
	MaxPartitions            = 1000
)

const (
	ErrorPartitionerClientRequired  = "database client is required"
	ErrorPartitionSpecRequired      = "partition spec is required"
	ErrorTableNameRequired          = "table name is required"
	ErrorInvalidPartitionType       = "invalid partition type"
	ErrorInvalidPartitionSize       = "partition size must be positive"
	ErrorColumnNotFound             = "partition column not found"
	ErrorUnsupportedColumnType      = "unsupported column type for partitioning"
	ErrorFailedToGetMinMax          = "failed to get min/max values"
	ErrorFailedToGeneratePartitions = "failed to generate partitions"
)

type PostgresPartitioner struct {
	client   DatabaseClient
	detector SchemaDetector
}

func NewPartitioner(client DatabaseClient, detector SchemaDetector) (*PostgresPartitioner, error) {
	if client == nil {
		return nil, fmt.Errorf(ErrorPartitionerClientRequired)
	}
	if detector == nil {
		return nil, fmt.Errorf("schema detector is required")
	}

	return &PostgresPartitioner{
		client:   client,
		detector: detector,
	}, nil
}

func (p *PostgresPartitioner) GeneratePartitions(ctx context.Context, tableName string, spec *types.PartitionSpec) ([]*types.Partition, error) {
	if tableName == "" {
		return nil, fmt.Errorf(ErrorTableNameRequired)
	}
	if spec == nil {
		return nil, fmt.Errorf(ErrorPartitionSpecRequired)
	}

	schema, err := p.detector.DetectSchema(ctx, tableName)
	if err != nil {
		return nil, fmt.Errorf("failed to detect schema: %w", err)
	}

	switch spec.Type {
	case types.PartitionTypePrimaryKey:
		return p.generatePrimaryKeyPartitions(ctx, schema, spec)
	case types.PartitionTypeTimestamp:
		return p.generateTimestampPartitions(ctx, schema, spec)
	case types.PartitionTypeRange:
		return p.generateRangePartitions(ctx, schema, spec)
	case types.PartitionTypeHash:
		return p.generateHashPartitions(spec)
	case types.PartitionTypeCustom:
		return p.generateCustomPartitions(spec)
	case types.PartitionTypeAdaptive:
		return p.generateAdaptivePartitions(ctx, schema, spec)
	case types.PartitionTypeSkewed:
		return p.generateSkewedPartitions(ctx, schema, spec)
	default:
		return nil, fmt.Errorf("%s: %s", ErrorInvalidPartitionType, spec.Type)
	}
}

func (p *PostgresPartitioner) GetOptimalPartitionSize(ctx context.Context, tableName string) (int64, error) {
	rowCount, err := p.client.GetTableRowCount(ctx, tableName)
	if err != nil {
		return 0, fmt.Errorf("failed to get row count: %w", err)
	}

	if rowCount <= MinPartitionSize {
		return rowCount, nil
	}

	optimalSize := int64(math.Sqrt(float64(rowCount)))
	if optimalSize < MinPartitionSize {
		optimalSize = MinPartitionSize
	}

	if rowCount/optimalSize > MaxPartitions {
		optimalSize = rowCount / MaxPartitions
	}

	return optimalSize, nil
}

func (p *PostgresPartitioner) BuildPartitionQuery(partition *types.Partition, baseQuery string) (string, error) {
	if partition == nil {
		return "", fmt.Errorf("partition is required")
	}
	if baseQuery == "" {
		return "", fmt.Errorf("base query is required")
	}

	if partition.Query != "" {
		return partition.Query, nil
	}

	if partition.Condition != "" {
		return p.appendWhereCondition(baseQuery, partition.Condition), nil
	}

	if partition.Column != "" && partition.StartValue != nil && partition.EndValue != nil {
		condition := fmt.Sprintf("%s >= %v AND %s < %v",
			partition.Column, partition.StartValue,
			partition.Column, partition.EndValue)
		return p.appendWhereCondition(baseQuery, condition), nil
	}

	return baseQuery, nil
}

func (p *PostgresPartitioner) generatePrimaryKeyPartitions(ctx context.Context, schema *types.Schema, spec *types.PartitionSpec) ([]*types.Partition, error) {
	primaryKeys := schema.PrimaryKeys
	if len(primaryKeys) == 0 {
		return nil, fmt.Errorf("table has no primary key")
	}

	pkColumn := primaryKeys[0]
	column, exist := schema.GetColumn(pkColumn)
	if !exist {
		return nil, fmt.Errorf("%s: %s", ErrorColumnNotFound, pkColumn)
	}

	if !p.isNumericType(column.StandardType) {
		return nil, fmt.Errorf("%s: %s", ErrorUnsupportedColumnType, column.StandardType)
	}

	return p.generateNumericRangePartitions(ctx, schema.TableName, pkColumn, spec)
}

func (p *PostgresPartitioner) generateTimestampPartitions(ctx context.Context, schema *types.Schema, spec *types.PartitionSpec) ([]*types.Partition, error) {
	column := spec.Column
	if column == "" {
		column = p.findTimestampColumn(schema)
		if column == "" {
			return nil, fmt.Errorf("no timestamp column found")
		}
	}

	col, exist := schema.GetColumn(column)
	if !exist {
		return nil, fmt.Errorf("%s: %s", ErrorColumnNotFound, column)
	}

	if !p.isTimestampType(col.StandardType) {
		return nil, fmt.Errorf("%s: %s", ErrorUnsupportedColumnType, col.StandardType)
	}

	return p.generateTimeRangePartitions(ctx, schema.TableName, column, spec)
}

func (p *PostgresPartitioner) generateRangePartitions(ctx context.Context, schema *types.Schema, spec *types.PartitionSpec) ([]*types.Partition, error) {
	if spec.Column == "" {
		return nil, fmt.Errorf("column is required for range partitioning")
	}

	column, exist := schema.GetColumn(spec.Column)
	if !exist {
		return nil, fmt.Errorf("%s: %s", ErrorColumnNotFound, spec.Column)
	}

	if p.isNumericType(column.StandardType) {
		return p.generateNumericRangePartitions(ctx, schema.TableName, spec.Column, spec)
	} else if p.isTimestampType(column.StandardType) {
		return p.generateTimeRangePartitions(ctx, schema.TableName, spec.Column, spec)
	}

	return nil, fmt.Errorf("%s: %s", ErrorUnsupportedColumnType, column.StandardType)
}

func (p *PostgresPartitioner) generateHashPartitions(spec *types.PartitionSpec) ([]*types.Partition, error) {
	buckets := spec.HashBuckets
	if buckets <= 0 {
		buckets = 10
	}

	var partitions []*types.Partition
	for i := 0; i < buckets; i++ {
		partition := &types.Partition{
			ID:     fmt.Sprintf("hash_%d", i),
			Name:   fmt.Sprintf("Hash Partition %d", i),
			Type:   types.PartitionTypeHash,
			Status: types.PartitionStatusPending,
		}

		if spec.Column != "" {
			partition.Column = spec.Column
			partition.Condition = fmt.Sprintf("abs(hashtext(%s::text)) %% %d = %d",
				spec.Column, buckets, i)
		} else {
			partition.Condition = fmt.Sprintf("abs(hashtext(ctid::text)) %% %d = %d",
				buckets, i)
		}

		partitions = append(partitions, partition)
	}

	return partitions, nil
}

func (p *PostgresPartitioner) generateCustomPartitions(spec *types.PartitionSpec) ([]*types.Partition, error) {
	if spec.CustomQuery == "" {
		return nil, fmt.Errorf("custom query is required for custom partitioning")
	}

	partition := &types.Partition{
		ID:     "custom_1",
		Name:   "Custom Partition",
		Type:   types.PartitionTypeCustom,
		Query:  spec.CustomQuery,
		Status: types.PartitionStatusPending,
	}

	return []*types.Partition{partition}, nil
}

func (p *PostgresPartitioner) generateNumericRangePartitions(ctx context.Context, tableName, column string, spec *types.PartitionSpec) ([]*types.Partition, error) {
	minVal, maxVal, err := p.getNumericMinMax(ctx, tableName, column)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToGetMinMax, err)
	}

	partitionSize := spec.Size
	if partitionSize <= 0 {
		partitionSize = DefaultPartitionSizeRows
	}

	step := (maxVal - minVal) / float64(spec.Size)
	if step < 1 {
		step = 1
	}

	var partitions []*types.Partition
	current := minVal
	partitionID := 0

	for current < maxVal {
		next := current + step
		if next > maxVal {
			next = maxVal
		}

		partition := &types.Partition{
			ID:         fmt.Sprintf("range_%d", partitionID),
			Name:       fmt.Sprintf("Range Partition %d", partitionID),
			Type:       types.PartitionTypePrimaryKey,
			Column:     column,
			StartValue: current,
			EndValue:   next,
			Status:     types.PartitionStatusPending,
		}

		partitions = append(partitions, partition)
		current = next
		partitionID++
	}

	return partitions, nil
}

func (p *PostgresPartitioner) generateTimeRangePartitions(ctx context.Context, tableName, column string, spec *types.PartitionSpec) ([]*types.Partition, error) {
	minTime, maxTime, err := p.getTimeMinMax(ctx, tableName, column)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToGetMinMax, err)
	}

	interval := p.parseTimeWindow(spec.TimeWindow)
	if interval == 0 {
		interval = 24 * time.Hour
	}

	var partitions []*types.Partition
	current := minTime
	partitionID := 0

	for current.Before(maxTime) {
		next := current.Add(interval)
		if next.After(maxTime) {
			next = maxTime
		}

		partition := &types.Partition{
			ID:         fmt.Sprintf("time_%d", partitionID),
			Name:       fmt.Sprintf("Time Partition %d", partitionID),
			Type:       types.PartitionTypeTimestamp,
			Column:     column,
			StartValue: current,
			EndValue:   next,
			Status:     types.PartitionStatusPending,
		}

		partitions = append(partitions, partition)
		current = next
		partitionID++
	}

	return partitions, nil
}

func (p *PostgresPartitioner) getNumericMinMax(ctx context.Context, tableName, column string) (float64, float64, error) {
	query := fmt.Sprintf(QueryMinMaxValues, column, column, tableName)

	var minVal, maxVal sql.NullFloat64
	err := p.client.QueryRow(ctx, query).Scan(&minVal, &maxVal)
	if err != nil {
		return 0, 0, err
	}

	if !minVal.Valid || !maxVal.Valid {
		return 0, 0, fmt.Errorf("no data found in column %s", column)
	}

	return minVal.Float64, maxVal.Float64, nil
}

func (p *PostgresPartitioner) getTimeMinMax(ctx context.Context, tableName, column string) (time.Time, time.Time, error) {
	query := fmt.Sprintf(QueryMinMaxValues, column, column, tableName)

	var minTime, maxTime sql.NullTime
	err := p.client.QueryRow(ctx, query).Scan(&minTime, &maxTime)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}

	if !minTime.Valid || !maxTime.Valid {
		return time.Time{}, time.Time{}, fmt.Errorf("no data found in column %s", column)
	}

	return minTime.Time, maxTime.Time, nil
}

func (p *PostgresPartitioner) isNumericType(dataType types.DataType) bool {
	switch dataType {
	case types.DataTypeInt8, types.DataTypeInt16, types.DataTypeInt32, types.DataTypeInt64,
		types.DataTypeUint8, types.DataTypeUint16, types.DataTypeUint32, types.DataTypeUint64,
		types.DataTypeFloat32, types.DataTypeFloat64, types.DataTypeDecimal:
		return true
	default:
		return false
	}
}

func (p *PostgresPartitioner) isTimestampType(dataType types.DataType) bool {
	switch dataType {
	case types.DataTypeDate, types.DataTypeTime, types.DataTypeTimestamp:
		return true
	default:
		return false
	}
}

func (p *PostgresPartitioner) findTimestampColumn(schema *types.Schema) string {
	for _, col := range schema.Columns {
		if p.isTimestampType(col.StandardType) {
			return col.Name
		}
	}
	return ""
}

func (p *PostgresPartitioner) parseTimeWindow(window string) time.Duration {
	if window == constants.DefaultEmptyString {
		return 0
	}

	window = strings.ToLower(strings.TrimSpace(window))

	if strings.HasSuffix(window, constants.TimeWindowHourSuffix) {
		if hours, err := strconv.Atoi(window[:len(window)-1]); err == nil {
			return time.Duration(hours) * time.Hour
		}
	}

	if strings.HasSuffix(window, constants.TimeWindowDaySuffix) {
		if days, err := strconv.Atoi(window[:len(window)-1]); err == nil {
			return time.Duration(days) * 24 * time.Hour
		}
	}

	if duration, err := time.ParseDuration(window); err == nil {
		return duration
	}

	return 0
}

func (p *PostgresPartitioner) appendWhereCondition(query, condition string) string {
	query = strings.TrimSpace(query)
	upperQuery := strings.ToUpper(query)

	if strings.Contains(upperQuery, "WHERE") {
		return fmt.Sprintf("%s AND (%s)", query, condition)
	}

	return fmt.Sprintf("%s WHERE %s", query, condition)
}

// generateAdaptivePartitions generates adaptive partitions based on data distribution
func (p *PostgresPartitioner) generateAdaptivePartitions(ctx context.Context, schema *types.Schema, spec *types.PartitionSpec) ([]*types.Partition, error) {
	column := spec.Column
	if column == "" {
		return nil, fmt.Errorf("column is required for adaptive partitioning")
	}

	// For now, fall back to range partitioning with optimized size
	// In a full implementation, this would analyze data distribution and create histogram-based partitions
	optimizedSpec := &types.PartitionSpec{
		Type:          types.PartitionTypeRange,
		Column:        column,
		Size:          spec.Size,
		SizeMB:        spec.SizeMB,
		MaxPartitions: spec.MaxPartitions,
		MinPartitions: spec.MinPartitions,
		Properties:    spec.Properties,
	}

	// Add table name to properties for the partitioning system
	if optimizedSpec.Properties == nil {
		optimizedSpec.Properties = make(map[string]interface{})
	}
	optimizedSpec.Properties[constants.PartitionKeyTableName] = schema.TableName

	return p.generateRangePartitions(ctx, schema, optimizedSpec)
}

// generateSkewedPartitions generates skew-aware partitions
func (p *PostgresPartitioner) generateSkewedPartitions(ctx context.Context, schema *types.Schema, spec *types.PartitionSpec) ([]*types.Partition, error) {
	column := spec.Column
	if column == "" {
		return nil, fmt.Errorf("column is required for skewed partitioning")
	}

	// For now, fall back to range partitioning with smaller partition sizes for skewed data
	// In a full implementation, this would analyze data skew and create density-aware partitions
	optimizedSpec := &types.PartitionSpec{
		Type:          types.PartitionTypeRange,
		Column:        column,
		Size:          spec.Size,
		SizeMB:        spec.SizeMB,
		MaxPartitions: spec.MaxPartitions,
		MinPartitions: spec.MinPartitions,
		Properties:    spec.Properties,
	}

	// Reduce partition size for skewed data
	if optimizedSpec.Size > 0 {
		optimizedSpec.Size = int64(float64(optimizedSpec.Size) * 0.7) // Reduce by 30%
	}

	// Add table name to properties for the partitioning system
	if optimizedSpec.Properties == nil {
		optimizedSpec.Properties = make(map[string]interface{})
	}
	optimizedSpec.Properties[constants.PartitionKeyTableName] = schema.TableName

	return p.generateRangePartitions(ctx, schema, optimizedSpec)
}
