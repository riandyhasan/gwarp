package batch

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	ErrorBatchRequired      = "batch is required"
	ErrorRecordsRequired    = "records are required"
	ErrorInvalidBatchSize   = "invalid batch size"
	ErrorSerializerNotFound = "serializer not found"
	ErrorCompressorNotFound = "compressor not found"
	ErrorProcessorRequired  = "processor is required"
	ErrorBatchTooLarge      = "batch size exceeds maximum"
	ErrorEmptyBatch         = "batch is empty"
)

const (
	MaxBatchSize   = 1000000
	MaxBatchSizeMB = 500
)

type DefaultManager struct {
	pool        Pool
	serializers map[SerializationFormat]Serializer
	compressors map[CompressionType]Compressor
}

func NewDefaultManager(pool Pool) *DefaultManager {
	if pool == nil {
		pool = NewDefaultPool(DefaultPoolSize, DefaultMaxRecords)
	}

	manager := &DefaultManager{
		pool:        pool,
		serializers: make(map[SerializationFormat]Serializer),
		compressors: make(map[CompressionType]Compressor),
	}

	manager.registerDefaultSerializers()
	manager.registerDefaultCompressors()

	return manager
}

func (m *DefaultManager) CreateBatch(records []map[string]interface{}, schema *types.Schema) (*types.Batch, error) {
	if len(records) == 0 {
		return nil, fmt.Errorf(ErrorRecordsRequired)
	}

	if len(records) > MaxBatchSize {
		return nil, fmt.Errorf("%s: %d records exceeds maximum %d", ErrorBatchTooLarge, len(records), MaxBatchSize)
	}

	batch := m.pool.Get()
	batch.Schema = schema
	batch.Records = make([]map[string]interface{}, len(records))
	copy(batch.Records, records)
	batch.Size = len(records)
	batch.CreatedAt = time.Now()

	if err := m.calculateBatchSize(batch); err != nil {
		m.pool.Put(batch)
		return nil, fmt.Errorf("failed to calculate batch size: %w", err)
	}

	if err := m.ValidateBatch(batch); err != nil {
		m.pool.Put(batch)
		return nil, fmt.Errorf("batch validation failed: %w", err)
	}

	return batch, nil
}

func (m *DefaultManager) SplitBatch(batch *types.Batch, maxSize int) ([]*types.Batch, error) {
	if batch == nil {
		return nil, fmt.Errorf(ErrorBatchRequired)
	}

	if maxSize <= 0 {
		return nil, fmt.Errorf(ErrorInvalidBatchSize)
	}

	if len(batch.Records) <= maxSize {
		return []*types.Batch{batch}, nil
	}

	var batches []*types.Batch
	for i := 0; i < len(batch.Records); i += maxSize {
		end := i + maxSize
		if end > len(batch.Records) {
			end = len(batch.Records)
		}

		subBatch, err := m.CreateBatch(batch.Records[i:end], batch.Schema)
		if err != nil {
			for _, b := range batches {
				m.pool.Put(b)
			}
			return nil, fmt.Errorf("failed to create sub-batch: %w", err)
		}

		subBatch.PartitionID = batch.PartitionID
		subBatch.StageID = batch.StageID
		subBatch.TraceID = batch.TraceID

		batches = append(batches, subBatch)
	}

	return batches, nil
}

func (m *DefaultManager) MergeBatches(batches []*types.Batch) (*types.Batch, error) {
	if len(batches) == 0 {
		return nil, fmt.Errorf("no batches to merge")
	}

	if len(batches) == 1 {
		return batches[0], nil
	}

	var allRecords []map[string]interface{}
	var totalSize int64
	var schema *types.Schema

	for i, batch := range batches {
		if batch == nil {
			return nil, fmt.Errorf("batch %d is nil", i)
		}

		if i == 0 {
			schema = batch.Schema
		}

		allRecords = append(allRecords, batch.Records...)
		totalSize += batch.SizeBytes
	}

	if len(allRecords) > MaxBatchSize {
		return nil, fmt.Errorf("%s: merged batch would have %d records", ErrorBatchTooLarge, len(allRecords))
	}

	mergedBatch, err := m.CreateBatch(allRecords, schema)
	if err != nil {
		return nil, fmt.Errorf("failed to create merged batch: %w", err)
	}

	return mergedBatch, nil
}

func (m *DefaultManager) ValidateBatch(batch *types.Batch) error {
	if batch == nil {
		return fmt.Errorf(ErrorBatchRequired)
	}

	if batch.Size != len(batch.Records) {
		return fmt.Errorf("batch size mismatch: size=%d, records=%d", batch.Size, len(batch.Records))
	}

	if len(batch.Records) == 0 {
		return fmt.Errorf(ErrorEmptyBatch)
	}

	if batch.Size > MaxBatchSize {
		return fmt.Errorf("%s: %d records", ErrorBatchTooLarge, batch.Size)
	}

	if batch.SizeBytes > constants.MaxBatchSizeMB*constants.BytesPerMB {
		return fmt.Errorf("%s: %d bytes exceeds maximum %d MB", ErrorBatchTooLarge, batch.SizeBytes, constants.MaxBatchSizeMB)
	}

	return nil
}

func (m *DefaultManager) GetPool() Pool {
	return m.pool
}

func (m *DefaultManager) GetSerializer(format SerializationFormat) (Serializer, error) {
	serializer, exists := m.serializers[format]
	if !exists {
		return nil, fmt.Errorf("%s: %s", ErrorSerializerNotFound, format)
	}
	return serializer, nil
}

func (m *DefaultManager) GetCompressor(compressionType CompressionType) (Compressor, error) {
	compressor, exists := m.compressors[compressionType]
	if !exists {
		return nil, fmt.Errorf("%s: %s", ErrorCompressorNotFound, compressionType)
	}
	return compressor, nil
}

func (m *DefaultManager) ProcessBatch(ctx context.Context, batch *types.Batch, processor Processor) (*types.Batch, error) {
	if batch == nil {
		return nil, fmt.Errorf(ErrorBatchRequired)
	}

	if processor == nil {
		return nil, fmt.Errorf(ErrorProcessorRequired)
	}

	if err := processor.ValidateBatch(batch); err != nil {
		return nil, fmt.Errorf("batch validation failed: %w", err)
	}

	processedBatch, err := processor.Process(ctx, batch)
	if err != nil {
		return nil, fmt.Errorf("batch processing failed: %w", err)
	}

	if err := m.ValidateBatch(processedBatch); err != nil {
		return nil, fmt.Errorf("processed batch validation failed: %w", err)
	}

	return processedBatch, nil
}

func (m *DefaultManager) GetBatchStats(batch *types.Batch) *BatchStats {
	if batch == nil {
		return nil
	}

	stats := &BatchStats{
		RecordCount: batch.Size,
		SizeBytes:   batch.SizeBytes,
	}

	if batch.Size > 0 {
		stats.AvgRecordSize = float64(batch.SizeBytes) / float64(batch.Size)
	}

	if batch.Schema != nil {
		stats.ColumnCount = len(batch.Schema.Columns)
	} else if len(batch.Records) > 0 {
		stats.ColumnCount = len(batch.Records[0])
	}

	stats.NullValues = m.countNullValues(batch)
	stats.UniqueColumns = m.countUniqueColumns(batch)

	return stats
}

func (m *DefaultManager) calculateBatchSize(batch *types.Batch) error {
	if batch == nil {
		return fmt.Errorf(ErrorBatchRequired)
	}

	serializer, err := m.GetSerializer(SerializationFormatJSON)
	if err != nil {
		return err
	}

	data, err := serializer.Serialize(batch)
	if err != nil {
		return fmt.Errorf("failed to serialize batch for size calculation: %w", err)
	}

	batch.SizeBytes = int64(len(data))
	return nil
}

func (m *DefaultManager) countNullValues(batch *types.Batch) int64 {
	var nullCount int64

	for _, record := range batch.Records {
		for _, value := range record {
			if value == nil {
				nullCount++
			}
		}
	}

	return nullCount
}

func (m *DefaultManager) countUniqueColumns(batch *types.Batch) int {
	columnSet := make(map[string]bool)

	for _, record := range batch.Records {
		for column := range record {
			columnSet[column] = true
		}
	}

	return len(columnSet)
}

func (m *DefaultManager) registerDefaultSerializers() {
	m.serializers[SerializationFormatJSON] = &JSONSerializer{}
}

func (m *DefaultManager) registerDefaultCompressors() {
	m.compressors[CompressionTypeNone] = &NoCompressor{}
}

type JSONSerializer struct{}

func (s *JSONSerializer) Serialize(batch *types.Batch) ([]byte, error) {
	return json.Marshal(batch)
}

func (s *JSONSerializer) Deserialize(data []byte) (*types.Batch, error) {
	var batch types.Batch
	if err := json.Unmarshal(data, &batch); err != nil {
		return nil, err
	}
	return &batch, nil
}

func (s *JSONSerializer) GetFormat() SerializationFormat {
	return SerializationFormatJSON
}

type NoCompressor struct{}

func (c *NoCompressor) Compress(data []byte) ([]byte, error) {
	return data, nil
}

func (c *NoCompressor) Decompress(data []byte) ([]byte, error) {
	return data, nil
}

func (c *NoCompressor) GetCompressionType() CompressionType {
	return CompressionTypeNone
}

func (c *NoCompressor) GetCompressionRatio(originalSize, compressedSize int64) float64 {
	return 1.0
}
