// internal/connectors/postgres/connector.go
package postgres

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	ErrorPostgresConfigRequired = "postgres config is required"
)

type PostgresConnector struct {
	config    *Config
	client    *Client
	connected bool
}

func NewPostgresConnector(config map[string]interface{}) (*PostgresConnector, error) {
	if config == nil {
		return nil, fmt.Errorf(ErrorPostgresConfigRequired)
	}

	pgConfig, err := ParseConfigFromMap(config)
	if err != nil {
		return nil, fmt.Errorf("failed to parse postgres config: %w", err)
	}

	client, err := NewClient(pgConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create postgres client: %w", err)
	}

	return &PostgresConnector{
		config: pgConfig,
		client: client,
	}, nil
}

// Connector interface implementation
func (c *PostgresConnector) Connect(ctx context.Context) error {
	if err := c.client.Connect(ctx); err != nil {
		return fmt.Errorf("failed to connect to postgres: %w", err)
	}
	c.connected = true
	return nil
}

func (c *PostgresConnector) Disconnect() error {
	if c.client != nil {
		if err := c.client.Close(); err != nil {
			return fmt.Errorf("failed to disconnect from postgres: %w", err)
		}
	}
	c.connected = false
	return nil
}

func (c *PostgresConnector) ValidateConfig() error {
	return c.config.Validate()
}

func (c *PostgresConnector) TestConnectivity(ctx context.Context) error {
	if !c.connected {
		return fmt.Errorf("not connected to database")
	}
	return c.client.Ping(ctx)
}

func (c *PostgresConnector) GetConnectorType() string {
	return "postgres"
}

func (c *PostgresConnector) IsConnected() bool {
	return c.connected && c.client != nil
}

func (c *PostgresConnector) DetectSchema(ctx context.Context) (*types.Schema, error) {
	if !c.connected {
		return nil, fmt.Errorf("not connected to database")
	}

	tableName := c.config.Table
	if tableName == "" {
		return nil, fmt.Errorf("table name is required for schema detection")
	}

	return c.client.GetTableSchema(ctx, tableName)
}

func (c *PostgresConnector) GeneratePartitions(ctx context.Context, spec *types.PartitionSpec) ([]*types.Partition, error) {
	if spec == nil {
		return nil, fmt.Errorf("partition spec is required")
	}

	if !c.connected {
		return nil, fmt.Errorf("not connected to database")
	}

	// Use the partitioner to generate partitions
	schemaDetector, err := NewSchemaDetector(c.client)
	if err != nil {
		return nil, fmt.Errorf("failed to create schema detector: %w", err)
	}

	partitioner, err := NewPartitioner(c.client, schemaDetector)
	if err != nil {
		return nil, fmt.Errorf("failed to create partitioner: %w", err)
	}

	return partitioner.GeneratePartitions(ctx, c.config.Table, spec)
}

func (c *PostgresConnector) GetOptimalPartitionSize(ctx context.Context) (int64, error) {
	if !c.connected {
		return 0, fmt.Errorf("not connected to database")
	}

	schemaDetector, err := NewSchemaDetector(c.client)
	if err != nil {
		return 0, fmt.Errorf("failed to create schema detector: %w", err)
	}

	partitioner, err := NewPartitioner(c.client, schemaDetector)
	if err != nil {
		return 0, fmt.Errorf("failed to create partitioner: %w", err)
	}

	return partitioner.GetOptimalPartitionSize(ctx, c.config.Table)
}

// SourceConnector implementation
func (c *PostgresConnector) ReadBatch(ctx context.Context, partition *types.Partition, batchSize int) (*types.Batch, error) {
	if !c.connected {
		return nil, fmt.Errorf("not connected to database")
	}

	// Build query based on partition
	baseQuery := fmt.Sprintf("SELECT * FROM %s", c.config.Table)
	if c.config.Query != "" {
		baseQuery = c.config.Query
	}

	// Apply partition conditions if available
	if partition != nil && partition.Condition != "" {
		baseQuery = fmt.Sprintf("%s WHERE %s", baseQuery, partition.Condition)
	} else if partition != nil && partition.Column != "" && partition.StartValue != nil && partition.EndValue != nil {
		condition := fmt.Sprintf("%s >= %v AND %s < %v",
			partition.Column, partition.StartValue,
			partition.Column, partition.EndValue)
		baseQuery = fmt.Sprintf("%s WHERE %s", baseQuery, condition)
	}

	// Add LIMIT clause
	baseQuery = fmt.Sprintf("%s LIMIT %d", baseQuery, batchSize)

	// Execute query
	rows, err := c.client.Query(ctx, baseQuery)
	if err != nil {
		return nil, fmt.Errorf("failed to execute query: %w", err)
	}
	defer rows.Close()

	// Get column names
	columns, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("failed to get columns: %w", err)
	}

	// Scan rows
	var records []map[string]interface{}
	for rows.Next() {
		values := make([]interface{}, len(columns))
		valuePtrs := make([]interface{}, len(columns))
		for i := range values {
			valuePtrs[i] = &values[i]
		}

		if err := rows.Scan(valuePtrs...); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		record := make(map[string]interface{})
		for i, col := range columns {
			val := values[i]
			record[col] = val
		}
		records = append(records, record)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}

	batch := &types.Batch{
		ID:        fmt.Sprintf("postgres_batch_%d", time.Now().UnixNano()),
		StageID:   "postgres-source",
		Size:      len(records),
		Records:   records,
		CreatedAt: time.Now(),
	}

	return batch, nil
}

func (c *PostgresConnector) GetReadSchema(ctx context.Context) (*types.Schema, error) {
	return c.DetectSchema(ctx)
}

func (c *PostgresConnector) EstimateRowCount(ctx context.Context) (int64, error) {
	if !c.connected {
		return 0, fmt.Errorf("not connected to database")
	}

	return c.client.GetTableRowCount(ctx, c.config.Table)
}

// Offset management methods
func (c *PostgresConnector) SetOffset(offsetKey string, offsetValue interface{}) error {
	// Store offset in a dedicated table or use the client's offset management
	return c.client.SetOffset(offsetKey, offsetValue)
}

func (c *PostgresConnector) GetOffset(offsetKey string) (interface{}, error) {
	// Retrieve offset from a dedicated table or use the client's offset management
	return c.client.GetOffset(offsetKey)
}

func (c *PostgresConnector) ResetOffset(offsetKey string) error {
	// Reset offset in a dedicated table or use the client's offset management
	return c.client.ResetOffset(offsetKey)
}

// SinkConnector implementation
func (c *PostgresConnector) WriteBatch(ctx context.Context, batch *types.Batch) error {
	if !c.connected {
		return fmt.Errorf("not connected to database")
	}

	if len(batch.Records) == 0 {
		return nil
	}

	// Extract column names from first record
	var columns []string
	if len(batch.Records) > 0 {
		for col := range batch.Records[0] {
			columns = append(columns, col)
		}
	}

	// Convert records to rows
	var rows [][]interface{}
	for _, record := range batch.Records {
		row := make([]interface{}, len(columns))
		for i, col := range columns {
			row[i] = record[col]
		}
		rows = append(rows, row)
	}

	// Use table name from config
	tableName := c.config.Table

	return c.client.BatchInsert(ctx, tableName, columns, rows)
}

func (c *PostgresConnector) PrepareTarget(ctx context.Context, schema *types.Schema) error {
	if !c.connected {
		return fmt.Errorf("not connected to database")
	}

	// Use table name from config
	tableName := c.config.Table

	// Check if table exists
	query := fmt.Sprintf("SELECT 1 FROM %s LIMIT 1", tableName)
	_, err := c.client.Query(ctx, query)
	if err != nil {
		// Table doesn't exist, create it
		if err := c.createTable(ctx, tableName, schema); err != nil {
			return fmt.Errorf("failed to create table %s: %w", tableName, err)
		}
	}

	return nil
}

// createTable creates a new table based on the provided schema
//
// Params:
// - ctx: the context for the operation
// - tableName: the name of the table to create
// - schema: the schema definition for the table
//
// Return:
// - error: any error that occurred during table creation
func (c *PostgresConnector) createTable(ctx context.Context, tableName string, schema *types.Schema) error {
	if schema == nil || len(schema.Columns) == 0 {
		return fmt.Errorf("schema is required for table creation")
	}

	// Build CREATE TABLE statement
	createSQL := c.buildCreateTableSQL(tableName, schema)

	// Execute the CREATE TABLE statement
	if _, err := c.client.Exec(ctx, createSQL); err != nil {
		return fmt.Errorf("failed to execute CREATE TABLE: %w", err)
	}

	// Create indexes if specified in the schema
	if err := c.createIndexes(ctx, tableName, schema); err != nil {
		return fmt.Errorf("failed to create indexes: %w", err)
	}

	return nil
}

// buildCreateTableSQL builds the CREATE TABLE SQL statement
//
// Params:
// - tableName: the name of the table to create
// - schema: the schema definition for the table
//
// Return:
// - string: the CREATE TABLE SQL statement
func (c *PostgresConnector) buildCreateTableSQL(tableName string, schema *types.Schema) string {
	var columns []string
	var primaryKeys []string

	// Build column definitions
	for _, col := range schema.Columns {
		columnDef := c.buildColumnDefinition(col)
		columns = append(columns, columnDef)

		// Track primary key columns
		if col.IsPrimaryKey {
			primaryKeys = append(primaryKeys, col.Name)
		}
	}

	// Build the CREATE TABLE statement
	createSQL := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (\n", tableName)
	createSQL += "  " + strings.Join(columns, ",\n  ")

	// Add primary key constraint if specified
	if len(primaryKeys) > 0 {
		createSQL += fmt.Sprintf(",\n  PRIMARY KEY (%s)", strings.Join(primaryKeys, ", "))
	}

	createSQL += "\n)"

	return createSQL
}

// buildColumnDefinition builds a column definition for CREATE TABLE
//
// Params:
// - col: the column definition
//
// Return:
// - string: the column definition SQL
func (c *PostgresConnector) buildColumnDefinition(col *types.Column) string {
	// Map standard types to PostgreSQL types
	pgType := c.mapToPostgreSQLType(col.DataType, col.StandardType)

	// Build the column definition
	columnDef := fmt.Sprintf("%s %s", col.Name, pgType)

	// Add NOT NULL constraint if specified
	if !col.Nullable {
		columnDef += " NOT NULL"
	}

	// Add default value if specified
	if col.DefaultValue != "" {
		columnDef += fmt.Sprintf(" DEFAULT %s", col.DefaultValue)
	}

	return columnDef
}

// mapToPostgreSQLType maps standard data types to PostgreSQL types
//
// Params:
// - dataType: the original data type string
// - standardType: the standard data type
//
// Return:
// - string: the PostgreSQL data type
func (c *PostgresConnector) mapToPostgreSQLType(dataType string, standardType types.DataType) string {
	switch standardType {
	case types.DataTypeInt8:
		return "SMALLINT"
	case types.DataTypeInt16:
		return "SMALLINT"
	case types.DataTypeInt32:
		return "INTEGER"
	case types.DataTypeInt64:
		return "BIGINT"
	case types.DataTypeUint8:
		return "SMALLINT"
	case types.DataTypeUint16:
		return "INTEGER"
	case types.DataTypeUint32:
		return "BIGINT"
	case types.DataTypeUint64:
		return "NUMERIC(20)"
	case types.DataTypeFloat32:
		return "REAL"
	case types.DataTypeFloat64:
		return "DOUBLE PRECISION"
	case types.DataTypeDecimal:
		return "NUMERIC"
	case types.DataTypeString:
		return "TEXT"
	case types.DataTypeBool:
		return "BOOLEAN"
	case types.DataTypeDate:
		return "DATE"
	case types.DataTypeTime:
		return "TIME"
	case types.DataTypeTimestamp:
		return "TIMESTAMP"
	case types.DataTypeJSON:
		return "JSONB"
	case types.DataTypeBinary:
		return "BYTEA"
	default:
		// Fallback to the original data type or TEXT
		if dataType != "" {
			return strings.ToUpper(dataType)
		}
		return "TEXT"
	}
}

// createIndexes creates indexes for the table based on the schema
//
// Params:
// - ctx: the context for the operation
// - tableName: the name of the table
// - schema: the schema definition
//
// Return:
// - error: any error that occurred during index creation
func (c *PostgresConnector) createIndexes(ctx context.Context, tableName string, schema *types.Schema) error {
	if schema.Indexes == nil || len(schema.Indexes) == 0 {
		return nil // No indexes to create
	}

	for _, index := range schema.Indexes {
		if err := c.createIndex(ctx, tableName, index); err != nil {
			return fmt.Errorf("failed to create index %s: %w", index.Name, err)
		}
	}

	return nil
}

// createIndex creates a single index
//
// Params:
// - ctx: the context for the operation
// - tableName: the name of the table
// - index: the index definition
//
// Return:
// - error: any error that occurred during index creation
func (c *PostgresConnector) createIndex(ctx context.Context, tableName string, index *types.Index) error {
	if len(index.Columns) == 0 {
		return fmt.Errorf("index must have at least one column")
	}

	// Build the CREATE INDEX statement
	indexSQL := fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s (%s)",
		index.Name, tableName, strings.Join(index.Columns, ", "))

	// Add index type if specified
	if index.Type != "" {
		indexSQL = strings.Replace(indexSQL, "CREATE INDEX", fmt.Sprintf("CREATE %s INDEX", strings.ToUpper(string(index.Type))), 1)
	}

	// Execute the CREATE INDEX statement
	if _, err := c.client.Exec(ctx, indexSQL); err != nil {
		return fmt.Errorf("failed to execute CREATE INDEX: %w", err)
	}

	return nil
}

func (c *PostgresConnector) GetWriteSchema(ctx context.Context) (*types.Schema, error) {
	return c.DetectSchema(ctx)
}

// Ensure PostgresConnector implements the required interfaces
var _ connectors.SourceConnector = (*PostgresConnector)(nil)
var _ connectors.SinkConnector = (*PostgresConnector)(nil)
