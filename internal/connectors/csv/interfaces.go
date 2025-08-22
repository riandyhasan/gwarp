package csv

import (
	"context"
	"io"

	"github.com/riandyhasan/gwarp/pkg/types"
)

//go:generate mockery --name=FileReader --output=./mocks
type FileReader interface {
	Open(ctx context.Context, filePath string) error
	Read(ctx context.Context, batchSize int) ([]map[string]interface{}, error)
	ReadAll(ctx context.Context) ([]map[string]interface{}, error)
	Close() error

	GetTotalRows() (int64, error)
	GetCurrentPosition() (int64, error)
	SetPosition(position int64) error

	GetSchema() (*types.Schema, error)
	GetHeaders() ([]string, error)
}

//go:generate mockery --name=FileWriter --output=./mocks
type FileWriter interface {
	Open(ctx context.Context, filePath string, headers []string) error
	Write(ctx context.Context, records []map[string]interface{}) error
	WriteRecord(ctx context.Context, record map[string]interface{}) error
	Flush() error
	Close() error

	GetWrittenRows() int64
	SetHeaders(headers []string) error
}

//go:generate mockery --name=SchemaDetector --output=./mocks
type SchemaDetector interface {
	DetectSchema(ctx context.Context, filePath string, sampleSize int) (*types.Schema, error)
	ValidateSchema(ctx context.Context, schema *types.Schema, filePath string) error
	GetColumnTypes(records []map[string]interface{}) map[string]types.DataType
}

//go:generate mockery --name=Partitioner --output=./mocks
type Partitioner interface {
	GeneratePartitions(ctx context.Context, filePath string, spec *types.PartitionSpec) ([]*types.Partition, error)
	GetOptimalPartitionSize(ctx context.Context, filePath string) (int64, error)
	GetFileSize(filePath string) (int64, error)
}

//go:generate mockery --name=Compressor --output=./mocks
type Compressor interface {
	IsCompressed(filePath string) bool
	GetReader(reader io.Reader, filePath string) (io.Reader, error)
	GetWriter(writer io.Writer, filePath string) (io.WriteCloser, error)
	GetSupportedExtensions() []string
}
