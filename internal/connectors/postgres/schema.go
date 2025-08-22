package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	QueryCheckTableExists = `
		SELECT EXISTS (
			SELECT FROM information_schema.tables 
			WHERE table_schema = COALESCE($1, 'public') 
			AND table_name = $2
		)`

	QueryTableStats = `
		SELECT 
			schemaname,
			tablename,
			attname,
			n_distinct,
			most_common_vals,
			most_common_freqs
		FROM pg_stats 
		WHERE schemaname = COALESCE($1, 'public') 
		AND tablename = $2`

	QueryTableSize = `
		SELECT pg_total_relation_size($1::regclass)`
)

const (
	ErrorTableNotFound   = "table not found"
	ErrorSchemaInvalid   = "schema is invalid"
	ErrorDetectionFailed = "schema detection failed"
	ErrorClientRequired  = "database client is required"
)

type PostgresSchemaDetector struct {
	client DatabaseClient
}

func NewSchemaDetector(client DatabaseClient) (*PostgresSchemaDetector, error) {
	if client == nil {
		return nil, fmt.Errorf(ErrorClientRequired)
	}

	return &PostgresSchemaDetector{
		client: client,
	}, nil
}

func (d *PostgresSchemaDetector) DetectSchema(ctx context.Context, tableName string) (*types.Schema, error) {
	if err := d.validateTable(ctx, tableName); err != nil {
		return nil, err
	}

	schema, err := d.client.GetTableSchema(ctx, tableName)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorDetectionFailed, err)
	}

	if err := d.enrichSchema(ctx, schema); err != nil {
		return nil, fmt.Errorf("failed to enrich schema: %w", err)
	}

	return schema, nil
}

func (d *PostgresSchemaDetector) ValidateSchema(ctx context.Context, schema *types.Schema) error {
	if schema == nil {
		return fmt.Errorf(ErrorSchemaInvalid)
	}

	if schema.TableName == "" {
		return fmt.Errorf("table name is required")
	}

	if len(schema.Columns) == 0 {
		return fmt.Errorf("schema must have at least one column")
	}

	if err := d.validateTable(ctx, schema.TableName); err != nil {
		return err
	}

	return d.validateColumns(schema.Columns)
}

func (d *PostgresSchemaDetector) GetPrimaryKeys(ctx context.Context, tableName string) ([]string, error) {
	schemaName, table := parseTableName(tableName)

	rows, err := d.client.Query(ctx, QueryPrimaryKeys, table, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query primary keys: %w", err)
	}
	defer rows.Close()

	var primaryKeys []string
	for rows.Next() {
		var columnName string
		if err := rows.Scan(&columnName); err != nil {
			return nil, fmt.Errorf("failed to scan primary key: %w", err)
		}
		primaryKeys = append(primaryKeys, columnName)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating primary keys: %w", err)
	}

	return primaryKeys, nil
}

func (d *PostgresSchemaDetector) GetIndexes(ctx context.Context, tableName string) ([]*types.Index, error) {
	schemaName, table := parseTableName(tableName)

	rows, err := d.client.Query(ctx, QueryIndexes, table, schemaName)
	if err != nil {
		return nil, fmt.Errorf("failed to query indexes: %w", err)
	}
	defer rows.Close()

	var indexes []*types.Index
	for rows.Next() {
		index, err := d.scanIndex(rows)
		if err != nil {
			return nil, fmt.Errorf("failed to scan index: %w", err)
		}
		indexes = append(indexes, index)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating indexes: %w", err)
	}

	return indexes, nil
}

func (d *PostgresSchemaDetector) validateTable(ctx context.Context, tableName string) error {
	schemaName, table := parseTableName(tableName)

	var exists bool
	err := d.client.QueryRow(ctx, QueryCheckTableExists, schemaName, table).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check table existence: %w", err)
	}

	if !exists {
		return fmt.Errorf("%s: %s", ErrorTableNotFound, tableName)
	}

	return nil
}

func (d *PostgresSchemaDetector) validateColumns(columns []*types.Column) error {
	if len(columns) == 0 {
		return fmt.Errorf("at least one column is required")
	}

	columnNames := make(map[string]bool)
	for i, col := range columns {
		if col.Name == "" {
			return fmt.Errorf("column %d: name is required", i)
		}

		if columnNames[col.Name] {
			return fmt.Errorf("duplicate column name: %s", col.Name)
		}
		columnNames[col.Name] = true

		if col.DataType == "" {
			return fmt.Errorf("column %s: data type is required", col.Name)
		}

		if col.StandardType == "" {
			return fmt.Errorf("column %s: standard type is required", col.Name)
		}
	}

	return nil
}

func (d *PostgresSchemaDetector) enrichSchema(ctx context.Context, schema *types.Schema) error {
	if err := d.setTableMetadata(ctx, schema); err != nil {
		return fmt.Errorf("failed to set table metadata: %w", err)
	}

	if err := d.markPrimaryKeyColumns(schema); err != nil {
		return fmt.Errorf("failed to mark primary key columns: %w", err)
	}

	return nil
}

func (d *PostgresSchemaDetector) setTableMetadata(ctx context.Context, schema *types.Schema) error {
	rowCount, err := d.client.GetTableRowCount(ctx, schema.TableName)
	if err != nil {
		return fmt.Errorf("failed to get row count: %w", err)
	}
	schema.RowCount = rowCount

	tableSize, err := d.getTableSize(ctx, schema.TableName)
	if err != nil {
		return fmt.Errorf("failed to get table size: %w", err)
	}
	schema.SizeBytes = tableSize

	return nil
}

func (d *PostgresSchemaDetector) markPrimaryKeyColumns(schema *types.Schema) error {
	primaryKeyMap := make(map[string]bool)
	for _, pkName := range schema.PrimaryKeys {
		primaryKeyMap[pkName] = true
	}

	for _, col := range schema.Columns {
		col.IsPrimaryKey = primaryKeyMap[col.Name]
	}

	return nil
}

func (d *PostgresSchemaDetector) getTableSize(ctx context.Context, tableName string) (int64, error) {
	var size sql.NullInt64
	err := d.client.QueryRow(ctx, QueryTableSize, tableName).Scan(&size)
	if err != nil {
		return 0, err
	}

	if size.Valid {
		return size.Int64, nil
	}

	return 0, nil
}

func (d *PostgresSchemaDetector) scanIndex(rows *sql.Rows) (*types.Index, error) {
	var index types.Index
	var indexType string
	var columnsArray string

	err := rows.Scan(
		&index.Name,
		&indexType,
		&index.IsUnique,
		&index.IsPrimary,
		&columnsArray,
	)
	if err != nil {
		return nil, err
	}

	index.Type = d.mapIndexType(indexType)
	index.Columns = d.parseColumnsArray(columnsArray)

	return &index, nil
}

func (d *PostgresSchemaDetector) mapIndexType(pgIndexType string) types.IndexType {
	switch strings.ToLower(pgIndexType) {
	case "btree":
		return types.IndexTypeBTree
	case "hash":
		return types.IndexTypeHash
	case "gin":
		return types.IndexTypeGIN
	case "gist":
		return types.IndexTypeGIST
	case "brin":
		return types.IndexTypeBitmap
	default:
		return types.IndexTypeBTree
	}
}

func (d *PostgresSchemaDetector) parseColumnsArray(columnsStr string) []string {
	columnsStr = strings.Trim(columnsStr, "{}")
	if columnsStr == "" {
		return []string{}
	}

	columns := strings.Split(columnsStr, ",")
	for i, col := range columns {
		columns[i] = strings.Trim(col, `"`)
	}

	return columns
}
