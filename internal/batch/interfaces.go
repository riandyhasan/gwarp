// internal/batch/interfaces.go
package batch

import (
	"context"

	"github.com/riandyhasan/gwarp/pkg/types"
)

//go:generate mockery --name=Processor --output=./mocks
type Processor interface {
	Process(ctx context.Context, batch *types.Batch) (*types.Batch, error)
	ProcessMultiple(ctx context.Context, batches []*types.Batch) ([]*types.Batch, error)
	GetProcessorType() ProcessorType
	ValidateBatch(batch *types.Batch) error
}

//go:generate mockery --name=Pool --output=./mocks
type Pool interface {
	Get() *types.Batch
	Put(batch *types.Batch)
	GetStats() *PoolStats
	Clear()
	Resize(newSize int)
}

//go:generate mockery --name=Serializer --output=./mocks
type Serializer interface {
	Serialize(batch *types.Batch) ([]byte, error)
	Deserialize(data []byte) (*types.Batch, error)
	GetFormat() SerializationFormat
}

//go:generate mockery --name=Compressor --output=./mocks
type Compressor interface {
	Compress(data []byte) ([]byte, error)
	Decompress(data []byte) ([]byte, error)
	GetCompressionType() CompressionType
	GetCompressionRatio(originalSize, compressedSize int64) float64
}

//go:generate mockery --name=Manager --output=./mocks
type Manager interface {
	CreateBatch(records []map[string]interface{}, schema *types.Schema) (*types.Batch, error)
	SplitBatch(batch *types.Batch, maxSize int) ([]*types.Batch, error)
	MergeBatches(batches []*types.Batch) (*types.Batch, error)
	ValidateBatch(batch *types.Batch) error

	GetPool() Pool
	GetSerializer(format SerializationFormat) (Serializer, error)
	GetCompressor(compressionType CompressionType) (Compressor, error)

	ProcessBatch(ctx context.Context, batch *types.Batch, processor Processor) (*types.Batch, error)
	GetBatchStats(batch *types.Batch) *BatchStats
}

type ProcessorType string

const (
	ProcessorTypeValidator   ProcessorType = "validator"
	ProcessorTypeTransformer ProcessorType = "transformer"
	ProcessorTypeFilter      ProcessorType = "filter"
	ProcessorTypeEnricher    ProcessorType = "enricher"
	ProcessorTypeAggregator  ProcessorType = "aggregator"
)

type SerializationFormat string

const (
	SerializationFormatJSON    SerializationFormat = "json"
	SerializationFormatBinary  SerializationFormat = "binary"
	SerializationFormatAvro    SerializationFormat = "avro"
	SerializationFormatParquet SerializationFormat = "parquet"
)

type CompressionType string

const (
	CompressionTypeNone CompressionType = "none"
	CompressionTypeGzip CompressionType = "gzip"
	CompressionTypeZstd CompressionType = "zstd"
	CompressionTypeLZ4  CompressionType = "lz4"
)

type PoolStats struct {
	TotalBatches     int   `json:"total_batches"`
	AvailableBatches int   `json:"available_batches"`
	InUseBatches     int   `json:"in_use_batches"`
	CreatedBatches   int64 `json:"created_batches"`
	ReusedBatches    int64 `json:"reused_batches"`
	MaxPoolSize      int   `json:"max_pool_size"`
}

type BatchStats struct {
	RecordCount      int     `json:"record_count"`
	SizeBytes        int64   `json:"size_bytes"`
	AvgRecordSize    float64 `json:"avg_record_size"`
	ColumnCount      int     `json:"column_count"`
	NullValues       int64   `json:"null_values"`
	UniqueColumns    int     `json:"unique_columns"`
	CompressionRatio float64 `json:"compression_ratio,omitempty"`
}
