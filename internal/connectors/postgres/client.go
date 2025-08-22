// internal/connectors/postgres/client.go
package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	_ "github.com/lib/pq"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	PostgresDriverName = "postgres"

	QueryTableSchema = `
		SELECT 
			column_name,
			data_type,
			is_nullable,
			column_default,
			character_maximum_length,
			numeric_precision,
			numeric_scale,
			ordinal_position
		FROM information_schema.columns 
		WHERE table_name = $1 AND table_schema = COALESCE($2, 'public')
		ORDER BY ordinal_position`

	QueryTableRowCount = "SELECT COUNT(*) FROM %s"

	QueryPrimaryKeys = `
		SELECT kcu.column_name
		FROM information_schema.table_constraints tc
		JOIN information_schema.key_column_usage kcu 
			ON tc.constraint_name = kcu.constraint_name
			AND tc.table_schema = kcu.table_schema
		WHERE tc.constraint_type = 'PRIMARY KEY'
			AND tc.table_name = $1 
			AND tc.table_schema = COALESCE($2, 'public')
		ORDER BY kcu.ordinal_position`

	QueryIndexes = `
		SELECT 
			i.relname as index_name,
			am.amname as index_type,
			ix.indisunique as is_unique,
			ix.indisprimary as is_primary,
			array_agg(a.attname ORDER BY c.ordinality) as columns
		FROM pg_class t
		JOIN pg_index ix ON t.oid = ix.indrelid
		JOIN pg_class i ON i.oid = ix.indexrelid
		JOIN pg_am am ON i.relam = am.oid
		JOIN unnest(ix.indkey) WITH ORDINALITY c(attnum, ordinality) ON true
		JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = c.attnum
		JOIN pg_namespace n ON t.relnamespace = n.oid
		WHERE t.relname = $1 AND n.nspname = COALESCE($2, 'public')
		GROUP BY i.relname, am.amname, ix.indisunique, ix.indisprimary`
)

const (
	ErrorDatabaseNotConnected = "database not connected"
	ErrorConfigRequired       = "config is required"
	ErrorFailedToOpen         = "failed to open database"
	ErrorFailedToPing         = "failed to ping database"
	ErrorFailedToQuery        = "failed to execute query"
	ErrorFailedToScan         = "failed to scan row"
	ErrorFailedToBeginTx      = "failed to begin transaction"
	ErrorFailedToCommit       = "failed to commit transaction"
	ErrorNoRowsAffected       = "no rows affected"
	ErrorIteratingRows        = "error iterating rows"
)

type Client struct {
	config *Config
	db     *sql.DB
}

func NewClient(config *Config) (*Client, error) {
	if config == nil {
		return nil, fmt.Errorf(ErrorConfigRequired)
	}

	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("config validation failed: %w", err)
	}

	return &Client{
		config: config,
	}, nil
}

func (c *Client) Connect(ctx context.Context) error {
	dsn := c.config.GetConnectionString()

	db, err := sql.Open(PostgresDriverName, dsn)
	if err != nil {
		return fmt.Errorf("%s: %w", ErrorFailedToOpen, err)
	}

	db.SetMaxOpenConns(c.config.MaxConns)
	db.SetMaxIdleConns(c.config.MaxConns / 2)
	db.SetConnMaxLifetime(time.Hour)

	ctx, cancel := context.WithTimeout(ctx, c.config.GetConnectionTimeout())
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return fmt.Errorf("%s: %w", ErrorFailedToPing, err)
	}

	c.db = db
	return nil
}

func (c *Client) Close() error {
	if c.db != nil {
		return c.db.Close()
	}
	return nil
}

func (c *Client) Ping(ctx context.Context) error {
	if c.db == nil {
		return fmt.Errorf(ErrorDatabaseNotConnected)
	}
	return c.db.PingContext(ctx)
}

func (c *Client) Query(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	if c.db == nil {
		return nil, fmt.Errorf(ErrorDatabaseNotConnected)
	}

	ctx, cancel := context.WithTimeout(ctx, c.config.GetQueryTimeout())
	defer cancel()

	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToQuery, err)
	}

	return rows, nil
}

func (c *Client) QueryRow(ctx context.Context, query string, args ...interface{}) *sql.Row {
	ctx, cancel := context.WithTimeout(ctx, c.config.GetQueryTimeout())
	defer cancel()

	return c.db.QueryRowContext(ctx, query, args...)
}

func (c *Client) Exec(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	if c.db == nil {
		return nil, fmt.Errorf(ErrorDatabaseNotConnected)
	}

	ctx, cancel := context.WithTimeout(ctx, c.config.GetQueryTimeout())
	defer cancel()

	result, err := c.db.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToQuery, err)
	}

	return result, nil
}

func (c *Client) BeginTx(ctx context.Context) (*sql.Tx, error) {
	if c.db == nil {
		return nil, fmt.Errorf(ErrorDatabaseNotConnected)
	}

	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToBeginTx, err)
	}

	return tx, nil
}

func (c *Client) GetTableSchema(ctx context.Context, tableName string) (*types.Schema, error) {
	schema, table := parseTableName(tableName)

	rows, err := c.Query(ctx, QueryTableSchema, table, schema)
	if err != nil {
		return nil, fmt.Errorf("failed to query table schema: %w", err)
	}
	defer rows.Close()

	var columns []*types.Column
	for rows.Next() {
		col, err := c.scanColumn(rows)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", ErrorFailedToScan, err)
		}
		columns = append(columns, col)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorIteratingRows, err)
	}

	primaryKeys, err := c.getPrimaryKeys(ctx, tableName)
	if err != nil {
		return nil, fmt.Errorf("failed to get primary keys: %w", err)
	}

	return &types.Schema{
		TableName:   tableName,
		Database:    c.config.Database,
		Namespace:   schema,
		Columns:     columns,
		PrimaryKeys: primaryKeys,
	}, nil
}

func (c *Client) GetTableRowCount(ctx context.Context, tableName string) (int64, error) {
	query := fmt.Sprintf(QueryTableRowCount, tableName)

	var count int64
	err := c.QueryRow(ctx, query).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to get row count: %w", err)
	}

	return count, nil
}

func (c *Client) BatchInsert(ctx context.Context, tableName string, columns []string, rows [][]interface{}) error {
	if len(rows) == 0 {
		return nil
	}

	tx, err := c.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	query := c.buildInsertQuery(tableName, columns, len(rows))
	args := c.flattenRows(rows)

	_, err = tx.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("failed to execute batch insert: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("%s: %w", ErrorFailedToCommit, err)
	}

	return nil
}

func (c *Client) scanColumn(rows *sql.Rows) (*types.Column, error) {
	var col types.Column
	var nullable, defaultVal, maxLength, precision, scale sql.NullString
	var position int

	err := rows.Scan(
		&col.Name,
		&col.DataType,
		&nullable,
		&defaultVal,
		&maxLength,
		&precision,
		&scale,
		&position,
	)
	if err != nil {
		return nil, err
	}

	col.Nullable = nullable.String == "YES"
	col.DefaultValue = defaultVal.String
	col.Position = position
	col.StandardType = c.mapPostgresToStandardType(col.DataType)

	if maxLength.Valid {
		if length := parseLength(maxLength.String); length > 0 {
			col.MaxLength = &length
		}
	}

	if precision.Valid {
		if prec := parseInt(precision.String); prec > 0 {
			col.Precision = &prec
		}
	}

	if scale.Valid {
		if sc := parseInt(scale.String); sc >= 0 {
			col.Scale = &sc
		}
	}

	return &col, nil
}

func (c *Client) getPrimaryKeys(ctx context.Context, tableName string) ([]string, error) {
	schema, table := parseTableName(tableName)

	rows, err := c.Query(ctx, QueryPrimaryKeys, table, schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var primaryKeys []string
	for rows.Next() {
		var columnName string
		if err := rows.Scan(&columnName); err != nil {
			return nil, fmt.Errorf("%s: %w", ErrorFailedToScan, err)
		}
		primaryKeys = append(primaryKeys, columnName)
	}

	return primaryKeys, rows.Err()
}

func (c *Client) buildInsertQuery(tableName string, columns []string, rowCount int) string {
	columnList := strings.Join(columns, ", ")

	var placeholders []string
	argIndex := 1

	for i := 0; i < rowCount; i++ {
		var rowPlaceholders []string
		for j := 0; j < len(columns); j++ {
			rowPlaceholders = append(rowPlaceholders, fmt.Sprintf("$%d", argIndex))
			argIndex++
		}
		placeholders = append(placeholders, "("+strings.Join(rowPlaceholders, ", ")+")")
	}

	return fmt.Sprintf("INSERT INTO %s (%s) VALUES %s",
		tableName, columnList, strings.Join(placeholders, ", "))
}

func (c *Client) flattenRows(rows [][]interface{}) []interface{} {
	var args []interface{}
	for _, row := range rows {
		args = append(args, row...)
	}
	return args
}

func (c *Client) mapPostgresToStandardType(pgType string) types.DataType {
	switch strings.ToLower(pgType) {
	case "smallint", "int2":
		return types.DataTypeInt16
	case "integer", "int", "int4":
		return types.DataTypeInt32
	case "bigint", "int8":
		return types.DataTypeInt64
	case "real", "float4":
		return types.DataTypeFloat32
	case "double precision", "float8":
		return types.DataTypeFloat64
	case "numeric", "decimal":
		return types.DataTypeDecimal
	case "character varying", "varchar", "character", "char", "text":
		return types.DataTypeString
	case "boolean", "bool":
		return types.DataTypeBool
	case "date":
		return types.DataTypeDate
	case "time", "time without time zone":
		return types.DataTypeTime
	case "timestamp", "timestamp without time zone", "timestamp with time zone":
		return types.DataTypeTimestamp
	case "interval":
		return types.DataTypeInterval
	case "bytea":
		return types.DataTypeBinary
	case "json", "jsonb":
		return types.DataTypeJSON
	case "uuid":
		return types.DataTypeUUID
	default:
		return types.DataTypeString
	}
}

func parseTableName(tableName string) (schema, table string) {
	parts := strings.Split(tableName, ".")
	if len(parts) == 2 {
		return parts[0], parts[1]
	}
	return "", tableName
}

func parseLength(s string) int64 {
	if s == "" {
		return 0
	}
	var length int64
	fmt.Sscanf(s, "%d", &length)
	return length
}

func parseInt(s string) int {
	if s == "" {
		return 0
	}
	var value int
	fmt.Sscanf(s, "%d", &value)
	return value
}

// Offset management methods
func (c *Client) SetOffset(offsetKey string, offsetValue interface{}) error {
	// Create offset table if it doesn't exist
	createTableSQL := `
		CREATE TABLE IF NOT EXISTS gwarp_offsets (
			offset_key VARCHAR(255) PRIMARY KEY,
			offset_value TEXT NOT NULL,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`

	if _, err := c.Exec(context.Background(), createTableSQL); err != nil {
		return fmt.Errorf("failed to create offset table: %w", err)
	}

	// Insert or update offset
	upsertSQL := `
		INSERT INTO gwarp_offsets (offset_key, offset_value, updated_at)
		VALUES ($1, $2, CURRENT_TIMESTAMP)
		ON CONFLICT (offset_key) 
		DO UPDATE SET 
			offset_value = EXCLUDED.offset_value,
			updated_at = CURRENT_TIMESTAMP`

	offsetValueStr := fmt.Sprintf("%v", offsetValue)
	if _, err := c.Exec(context.Background(), upsertSQL, offsetKey, offsetValueStr); err != nil {
		return fmt.Errorf("failed to set offset: %w", err)
	}

	return nil
}

func (c *Client) GetOffset(offsetKey string) (interface{}, error) {
	// Create offset table if it doesn't exist
	createTableSQL := `
		CREATE TABLE IF NOT EXISTS gwarp_offsets (
			offset_key VARCHAR(255) PRIMARY KEY,
			offset_value TEXT NOT NULL,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`

	if _, err := c.Exec(context.Background(), createTableSQL); err != nil {
		return nil, fmt.Errorf("failed to create offset table: %w", err)
	}

	// Get offset value
	querySQL := `SELECT offset_value FROM gwarp_offsets WHERE offset_key = $1`
	var offsetValueStr string
	err := c.QueryRow(context.Background(), querySQL, offsetKey).Scan(&offsetValueStr)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil // No offset found
		}
		return nil, fmt.Errorf("failed to get offset: %w", err)
	}

	return offsetValueStr, nil
}

func (c *Client) ResetOffset(offsetKey string) error {
	// Create offset table if it doesn't exist
	createTableSQL := `
		CREATE TABLE IF NOT EXISTS gwarp_offsets (
			offset_key VARCHAR(255) PRIMARY KEY,
			offset_value TEXT NOT NULL,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`

	if _, err := c.Exec(context.Background(), createTableSQL); err != nil {
		return fmt.Errorf("failed to create offset table: %w", err)
	}

	// Delete offset
	deleteSQL := `DELETE FROM gwarp_offsets WHERE offset_key = $1`
	if _, err := c.Exec(context.Background(), deleteSQL, offsetKey); err != nil {
		return fmt.Errorf("failed to reset offset: %w", err)
	}

	return nil
}
