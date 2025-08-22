// internal/connectors/postgres/interfaces.go
package postgres

import (
	"context"
	"database/sql"

	"github.com/riandyhasan/gwarp/pkg/types"
)

//go:generate mockery --name=DatabaseClient --output=./mocks
type DatabaseClient interface {
	Connect(ctx context.Context) error
	Close() error
	Ping(ctx context.Context) error

	Query(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error)
	QueryRow(ctx context.Context, query string, args ...interface{}) *sql.Row
	Exec(ctx context.Context, query string, args ...interface{}) (sql.Result, error)

	BeginTx(ctx context.Context) (*sql.Tx, error)

	GetTableSchema(ctx context.Context, tableName string) (*types.Schema, error)
	GetTableRowCount(ctx context.Context, tableName string) (int64, error)

	BatchInsert(ctx context.Context, tableName string, columns []string, rows [][]interface{}) error
}

//go:generate mockery --name=SchemaDetector --output=./mocks
type SchemaDetector interface {
	DetectSchema(ctx context.Context, tableName string) (*types.Schema, error)
	ValidateSchema(ctx context.Context, schema *types.Schema) error
	GetPrimaryKeys(ctx context.Context, tableName string) ([]string, error)
	GetIndexes(ctx context.Context, tableName string) ([]*types.Index, error)
}

//go:generate mockery --name=Partitioner --output=./mocks
type Partitioner interface {
	GeneratePartitions(ctx context.Context, tableName string, spec *types.PartitionSpec) ([]*types.Partition, error)
	GetOptimalPartitionSize(ctx context.Context, tableName string) (int64, error)
	BuildPartitionQuery(partition *types.Partition, baseQuery string) (string, error)
}
