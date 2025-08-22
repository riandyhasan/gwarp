// internal/connectors/csv/partitioner.go
package csv

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	BytesPerMB               = constants.BytesPerMB
	DefaultPartitionSizeRows = 50000
	DefaultPartitionSizeMB   = 100
	MinPartitionSize         = 1000
	MaxPartitions            = 1000
)

const (
	ErrorPartitionSpecRequired = "partition spec is required"
	ErrorInvalidPartitionSpec  = "invalid partition specification"
	ErrorFileNotAccessible     = "file not accessible"
)

type PartitionInfo struct {
	FilePath      string    `json:"file_path"`
	FileSize      int64     `json:"file_size"`
	FileSizeMB    int64     `json:"file_size_mb"`
	EstimatedRows int64     `json:"estimated_rows"`
	ModTime       time.Time `json:"mod_time"`
	Extension     string    `json:"extension"`
}

type CSVPartitioner struct{}

func NewCSVPartitioner() *CSVPartitioner {
	return &CSVPartitioner{}
}

func (p *CSVPartitioner) GeneratePartitions(ctx context.Context, filePath string, spec *types.PartitionSpec) ([]*types.Partition, error) {
	if filePath == "" {
		return nil, fmt.Errorf(ErrorFilePathRequired)
	}

	if spec == nil {
		return nil, fmt.Errorf(ErrorPartitionSpecRequired)
	}

	fileInfo, err := os.Stat(filePath)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFileNotAccessible, err)
	}

	switch spec.Type {
	case types.PartitionTypeFileSize:
		return p.generateFileSizePartitions(filePath, fileInfo, spec)
	case types.PartitionTypeRange:
		return p.generateRowRangePartitions(filePath, fileInfo, spec)
	case types.PartitionTypeCustom:
		return p.generateCustomPartitions(filePath, spec)
	default:
		return p.generateOptimalPartitions(filePath, fileInfo, spec)
	}
}

func (p *CSVPartitioner) GetOptimalPartitionSize(ctx context.Context, filePath string) (int64, error) {
	if filePath == "" {
		return 0, fmt.Errorf(ErrorFilePathRequired)
	}

	fileSize, err := p.GetFileSize(filePath)
	if err != nil {
		return 0, err
	}

	fileSizeMB := fileSize / BytesPerMB

	if fileSizeMB <= DefaultPartitionSizeMB {
		return DefaultPartitionSizeRows, nil
	}

	optimalPartitions := int64(math.Sqrt(float64(fileSizeMB)))
	if optimalPartitions < 2 {
		optimalPartitions = 2
	}
	if optimalPartitions > MaxPartitions {
		optimalPartitions = MaxPartitions
	}

	optimalSize := (fileSize / optimalPartitions) / 1000
	if optimalSize < MinPartitionSize {
		optimalSize = MinPartitionSize
	}

	return optimalSize, nil
}

func (p *CSVPartitioner) GetFileSize(filePath string) (int64, error) {
	fileInfo, err := os.Stat(filePath)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", ErrorFileNotAccessible, err)
	}
	return fileInfo.Size(), nil
}

func (p *CSVPartitioner) generateFileSizePartitions(filePath string, fileInfo os.FileInfo, spec *types.PartitionSpec) ([]*types.Partition, error) {
	fileSize := fileInfo.Size()
	partitionSizeBytes := spec.SizeMB * BytesPerMB

	if partitionSizeBytes <= 0 {
		partitionSizeBytes = DefaultPartitionSizeMB * BytesPerMB
	}

	numPartitions := int(math.Ceil(float64(fileSize) / float64(partitionSizeBytes)))
	if numPartitions > MaxPartitions {
		numPartitions = MaxPartitions
		partitionSizeBytes = fileSize / int64(numPartitions)
	}

	var partitions []*types.Partition
	for i := 0; i < numPartitions; i++ {
		startByte := int64(i) * partitionSizeBytes
		endByte := startByte + partitionSizeBytes
		if endByte > fileSize {
			endByte = fileSize
		}

		partition := &types.Partition{
			ID:              fmt.Sprintf("file_partition_%d", i),
			Name:            fmt.Sprintf("File Partition %d", i),
			Type:            types.PartitionTypeFileSize,
			StartValue:      startByte,
			EndValue:        endByte,
			EstimatedSizeMB: (endByte - startByte) / BytesPerMB,
			Status:          types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"file_path":  filePath,
				"start_byte": startByte,
				"end_byte":   endByte,
			},
		}

		partitions = append(partitions, partition)
	}

	return partitions, nil
}

func (p *CSVPartitioner) generateRowRangePartitions(filePath string, fileInfo os.FileInfo, spec *types.PartitionSpec) ([]*types.Partition, error) {
	estimatedRows, err := p.estimateRowCount(filePath, fileInfo)
	if err != nil {
		return nil, fmt.Errorf("failed to estimate row count: %w", err)
	}

	partitionSize := spec.Size
	if partitionSize <= 0 {
		partitionSize = DefaultPartitionSizeRows
	}

	numPartitions := int(math.Ceil(float64(estimatedRows) / float64(partitionSize)))
	if numPartitions > MaxPartitions {
		numPartitions = MaxPartitions
		partitionSize = estimatedRows / int64(numPartitions)
	}

	var partitions []*types.Partition
	for i := 0; i < numPartitions; i++ {
		startRow := int64(i) * partitionSize
		endRow := startRow + partitionSize
		if endRow > estimatedRows {
			endRow = estimatedRows
		}

		partition := &types.Partition{
			ID:              fmt.Sprintf("row_partition_%d", i),
			Name:            fmt.Sprintf("Row Partition %d", i),
			Type:            types.PartitionTypeRange,
			StartValue:      startRow,
			EndValue:        endRow,
			EstimatedRows:   endRow - startRow,
			EstimatedSizeMB: p.estimatePartitionSize(fileInfo.Size(), estimatedRows, endRow-startRow),
			Status:          types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"file_path": filePath,
				"start_row": startRow,
				"end_row":   endRow,
			},
		}

		partitions = append(partitions, partition)
	}

	return partitions, nil
}

func (p *CSVPartitioner) generateCustomPartitions(filePath string, spec *types.PartitionSpec) ([]*types.Partition, error) {
	if spec.CustomQuery == "" {
		return nil, fmt.Errorf("custom query is required for custom partitioning")
	}

	partition := &types.Partition{
		ID:     "custom_partition_1",
		Name:   "Custom Partition",
		Type:   types.PartitionTypeCustom,
		Query:  spec.CustomQuery,
		Status: types.PartitionStatusPending,
		Properties: map[string]interface{}{
			"file_path": filePath,
			"query":     spec.CustomQuery,
		},
	}

	return []*types.Partition{partition}, nil
}

func (p *CSVPartitioner) generateOptimalPartitions(filePath string, fileInfo os.FileInfo, spec *types.PartitionSpec) ([]*types.Partition, error) {
	fileSize := fileInfo.Size()
	fileSizeMB := fileSize / BytesPerMB

	if fileSizeMB <= DefaultPartitionSizeMB {
		return p.generateSinglePartition(filePath, fileInfo)
	}

	if spec.Size > 0 {
		return p.generateRowRangePartitions(filePath, fileInfo, spec)
	}

	if spec.SizeMB > 0 {
		return p.generateFileSizePartitions(filePath, fileInfo, spec)
	}

	optimalSpec := &types.PartitionSpec{
		Type:   types.PartitionTypeFileSize,
		SizeMB: DefaultPartitionSizeMB,
	}

	return p.generateFileSizePartitions(filePath, fileInfo, optimalSpec)
}

func (p *CSVPartitioner) generateSinglePartition(filePath string, fileInfo os.FileInfo) ([]*types.Partition, error) {
	partition := &types.Partition{
		ID:              "single_partition",
		Name:            "Single Partition",
		Type:            types.PartitionTypeFileSize,
		StartValue:      int64(0),
		EndValue:        fileInfo.Size(),
		EstimatedSizeMB: fileInfo.Size() / BytesPerMB,
		Status:          types.PartitionStatusPending,
		Properties: map[string]interface{}{
			"file_path":  filePath,
			"start_byte": int64(0),
			"end_byte":   fileInfo.Size(),
		},
	}

	return []*types.Partition{partition}, nil
}

func (p *CSVPartitioner) estimateRowCount(filePath string, fileInfo os.FileInfo) (int64, error) {
	// Sample size for estimation (1MB)
	sampleSize := int64(constants.BytesPerMB)
	if fileInfo.Size() < sampleSize {
		sampleSize = fileInfo.Size()
	}

	file, err := os.Open(filePath)
	if err != nil {
		return 0, fmt.Errorf("failed to open file for sampling: %w", err)
	}
	defer file.Close()

	buffer := make([]byte, sampleSize)
	n, err := file.Read(buffer)
	if err != nil && err.Error() != "EOF" {
		return 0, fmt.Errorf("failed to read sample: %w", err)
	}

	if n == 0 {
		return 0, nil
	}

	lineCount := int64(0)
	for i := 0; i < n; i++ {
		if buffer[i] == '\n' {
			lineCount++
		}
	}

	if lineCount == 0 {
		return 1, nil
	}

	avgBytesPerLine := float64(sampleSize) / float64(lineCount)
	estimatedRows := int64(float64(fileInfo.Size()) / avgBytesPerLine)

	return estimatedRows, nil
}

func (p *CSVPartitioner) estimatePartitionSize(totalFileSize, totalRows, partitionRows int64) int64 {
	if totalRows == 0 {
		return 0
	}

	avgBytesPerRow := float64(totalFileSize) / float64(totalRows)
	partitionSizeBytes := int64(float64(partitionRows) * avgBytesPerRow)

	return partitionSizeBytes / BytesPerMB
}

func (p *CSVPartitioner) ValidatePartitionSpec(spec *types.PartitionSpec) error {
	if spec == nil {
		return fmt.Errorf(ErrorPartitionSpecRequired)
	}

	switch spec.Type {
	case types.PartitionTypeFileSize:
		if spec.SizeMB <= 0 {
			return fmt.Errorf("partition size in MB must be positive for file size partitioning")
		}
	case types.PartitionTypeRange:
		if spec.Size <= 0 {
			return fmt.Errorf("partition size in rows must be positive for range partitioning")
		}
	case types.PartitionTypeCustom:
		if spec.CustomQuery == "" {
			return fmt.Errorf("custom query is required for custom partitioning")
		}
	}

	if spec.MaxPartitions > 0 && spec.MaxPartitions > MaxPartitions {
		return fmt.Errorf("max partitions cannot exceed %d", MaxPartitions)
	}

	return nil
}

func (p *CSVPartitioner) GetPartitionInfo(filePath string) (*PartitionInfo, error) {
	fileInfo, err := os.Stat(filePath)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFileNotAccessible, err)
	}

	estimatedRows, err := p.estimateRowCount(filePath, fileInfo)
	if err != nil {
		return nil, fmt.Errorf("failed to estimate row count: %w", err)
	}

	return &PartitionInfo{
		FilePath:      filePath,
		FileSize:      fileInfo.Size(),
		FileSizeMB:    fileInfo.Size() / BytesPerMB,
		EstimatedRows: estimatedRows,
		ModTime:       fileInfo.ModTime(),
		Extension:     filepath.Ext(filePath),
	}, nil
}
