package strategies

import (
	"context"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/internal/partitioning"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// AdaptivePartitioningStrategy implements histogram-based adaptive partitioning
type AdaptivePartitioningStrategy struct {
	analyzer partitioning.DataAnalyzer
}

// NewAdaptivePartitioningStrategy creates a new adaptive partitioning strategy
func NewAdaptivePartitioningStrategy(analyzer partitioning.DataAnalyzer) *AdaptivePartitioningStrategy {
	return &AdaptivePartitioningStrategy{
		analyzer: analyzer,
	}
}

// GetStrategyName returns the strategy name
func (s *AdaptivePartitioningStrategy) GetStrategyName() string {
	return "adaptive"
}

// ValidateSpec validates the partition specification
func (s *AdaptivePartitioningStrategy) ValidateSpec(spec *types.PartitionSpec) error {
	if spec.Column == "" {
		return fmt.Errorf("column is required for adaptive partitioning")
	}
	if spec.Size <= 0 && spec.SizeMB <= 0 {
		return fmt.Errorf("either size or size_mb must be specified for adaptive partitioning")
	}
	return nil
}

// EstimatePartitionCount estimates the number of partitions
func (s *AdaptivePartitioningStrategy) EstimatePartitionCount(ctx context.Context, spec *types.PartitionSpec) (int, error) {
	if s.analyzer == nil {
		// Fallback estimation
		if spec.Size > 0 {
			return int(math.Ceil(float64(constants.MaxPartitionSize) / float64(spec.Size))), nil // Assume max partition size rows
		}
		return 10, nil // Default to 10 partitions
	}

	tableName, ok := spec.Properties[constants.PartitionKeyTableName].(string)
	if !ok {
		return 10, nil
	}

	distribution, err := s.analyzer.AnalyzeDistribution(ctx, tableName, spec.Column)
	if err != nil {
		return 10, nil
	}

	if spec.Size > 0 {
		return int(math.Ceil(float64(distribution.TotalRows) / float64(spec.Size))), nil
	}

	// Estimate based on size in MB
	avgRowSize := float64(constants.DefaultRecordSizeKB * constants.BytesPerKB) // Assume default record size per row
	rowsPerMB := int64(constants.BytesPerMB / avgRowSize)
	return int(math.Ceil(float64(distribution.TotalRows) / float64(rowsPerMB*spec.SizeMB))), nil
}

// GeneratePartitions creates adaptive partitions based on data distribution
func (s *AdaptivePartitioningStrategy) GeneratePartitions(ctx context.Context, spec *types.PartitionSpec) ([]*types.Partition, error) {
	if err := s.ValidateSpec(spec); err != nil {
		return nil, err
	}

	tableName, ok := spec.Properties[constants.PartitionKeyTableName].(string)
	if !ok {
		return nil, fmt.Errorf("table_name is required in properties for adaptive partitioning")
	}

	// Analyze data distribution
	distribution, err := s.analyzer.AnalyzeDistribution(ctx, tableName, spec.Column)
	if err != nil {
		return nil, fmt.Errorf("failed to analyze data distribution: %w", err)
	}

	// Determine target rows per partition
	targetRows := spec.Size
	if targetRows <= 0 {
		// Calculate based on size in MB
		avgRowSize := float64(constants.DefaultRecordSizeKB * constants.BytesPerKB) // Assume default record size per row
		rowsPerMB := int64(constants.BytesPerMB / avgRowSize)
		targetRows = rowsPerMB * spec.SizeMB
	}

	// Generate partitions based on histogram
	return s.generateHistogramBasedPartitions(spec, distribution, targetRows)
}

// generateHistogramBasedPartitions creates partitions based on histogram data
func (s *AdaptivePartitioningStrategy) generateHistogramBasedPartitions(spec *types.PartitionSpec, distribution *partitioning.DataDistribution, targetRows int64) ([]*types.Partition, error) {
	var partitions []*types.Partition
	partitionID := 0
	currentRows := int64(0)
	var currentStart interface{} = distribution.MinValue

	// Sort histogram bins by start value
	sort.Slice(distribution.Histogram, func(i, j int) bool {
		// Simple comparison - in a real implementation, you'd need proper type-aware comparison
		return fmt.Sprintf("%v", distribution.Histogram[i].StartValue) < fmt.Sprintf("%v", distribution.Histogram[j].StartValue)
	})

	for _, bin := range distribution.Histogram {
		if currentRows+bin.Count > targetRows && currentRows > 0 {
			// Create partition
			partition := &types.Partition{
				ID:         fmt.Sprintf("adaptive_%d", partitionID),
				Name:       fmt.Sprintf("Adaptive Partition %d", partitionID),
				Type:       types.PartitionTypeAdaptive,
				Column:     spec.Column,
				StartValue: currentStart,
				EndValue:   bin.StartValue,
				Status:     types.PartitionStatusPending,
				Properties: map[string]interface{}{
					"partitioning_strategy": "adaptive",
					"actual_rows":           currentRows,
					"target_rows":           targetRows,
					"data_skewness":         distribution.Skewness,
				},
				CreatedAt: time.Now(),
			}

			partitions = append(partitions, partition)
			partitionID++
			currentRows = 0
			currentStart = bin.StartValue
		}

		currentRows += bin.Count
	}

	// Create final partition if there are remaining rows
	if currentRows > 0 {
		partition := &types.Partition{
			ID:         fmt.Sprintf("adaptive_%d", partitionID),
			Name:       fmt.Sprintf("Adaptive Partition %d", partitionID),
			Type:       types.PartitionTypeAdaptive,
			Column:     spec.Column,
			StartValue: currentStart,
			EndValue:   distribution.MaxValue,
			Status:     types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partitioning_strategy": "adaptive",
				"actual_rows":           currentRows,
				"target_rows":           targetRows,
				"data_skewness":         distribution.Skewness,
			},
			CreatedAt: time.Now(),
		}

		partitions = append(partitions, partition)
	}

	// Apply partition limits
	if spec.MaxPartitions > 0 && len(partitions) > spec.MaxPartitions {
		partitions = s.mergePartitions(partitions, spec.MaxPartitions)
	}

	if spec.MinPartitions > 0 && len(partitions) < spec.MinPartitions {
		partitions = s.splitPartitions(partitions, spec.MinPartitions)
	}

	return partitions, nil
}

// mergePartitions merges partitions to meet the maximum partition limit
func (s *AdaptivePartitioningStrategy) mergePartitions(partitions []*types.Partition, maxPartitions int) []*types.Partition {
	if len(partitions) <= maxPartitions {
		return partitions
	}

	// Simple merging strategy: merge adjacent partitions
	merged := make([]*types.Partition, 0, maxPartitions)
	partitionsPerMerged := len(partitions) / maxPartitions
	remainder := len(partitions) % maxPartitions

	partitionIndex := 0
	for i := 0; i < maxPartitions; i++ {
		startIdx := partitionIndex
		count := partitionsPerMerged
		if i < remainder {
			count++
		}
		endIdx := startIdx + count

		if startIdx >= len(partitions) {
			break
		}

		// Merge partitions from startIdx to endIdx
		mergedPartition := s.mergePartitionRange(partitions[startIdx:endIdx], i)
		merged = append(merged, mergedPartition)
		partitionIndex = endIdx
	}

	return merged
}

// mergePartitionRange merges a range of partitions
func (s *AdaptivePartitioningStrategy) mergePartitionRange(partitionRange []*types.Partition, newID int) *types.Partition {
	if len(partitionRange) == 0 {
		return nil
	}

	if len(partitionRange) == 1 {
		return partitionRange[0]
	}

	// Merge the range
	startValue := partitionRange[0].StartValue
	endValue := partitionRange[len(partitionRange)-1].EndValue

	var totalRows int64
	for _, p := range partitionRange {
		if rows, ok := p.Properties[constants.PartitionKeyActualRows].(int64); ok {
			totalRows += rows
		}
	}

	return &types.Partition{
		ID:         fmt.Sprintf("adaptive_merged_%d", newID),
		Name:       fmt.Sprintf("Merged Adaptive Partition %d", newID),
		Type:       types.PartitionTypeAdaptive,
		Column:     partitionRange[0].Column,
		StartValue: startValue,
		EndValue:   endValue,
		Status:     types.PartitionStatusPending,
		Properties: map[string]interface{}{
			"partitioning_strategy": "adaptive_merged",
			"actual_rows":           totalRows,
			"merged_partitions":     len(partitionRange),
		},
		CreatedAt: time.Now(),
	}
}

// splitPartitions splits partitions to meet the minimum partition limit
func (s *AdaptivePartitioningStrategy) splitPartitions(partitions []*types.Partition, minPartitions int) []*types.Partition {
	if len(partitions) >= minPartitions {
		return partitions
	}

	// Simple splitting strategy: split the largest partitions
	split := make([]*types.Partition, 0, minPartitions)
	split = append(split, partitions...)

	// Sort partitions by size (estimated rows) to split the largest ones
	sort.Slice(split, func(i, j int) bool {
		rowsI, _ := split[i].Properties[constants.PartitionKeyActualRows].(int64)
		rowsJ, _ := split[j].Properties[constants.PartitionKeyActualRows].(int64)
		return rowsI > rowsJ
	})

	// Split partitions until we reach the minimum
	for len(split) < minPartitions {
		if len(split) == 0 {
			break
		}

		// Split the largest partition
		largest := split[0]
		split = split[1:]

		// Create two new partitions from the largest one
		midValue := s.calculateMidValue(largest.StartValue, largest.EndValue)
		rows, _ := largest.Properties[constants.PartitionKeyActualRows].(int64)
		halfRows := rows / 2

		partition1 := &types.Partition{
			ID:         fmt.Sprintf("%s_split_1", largest.ID),
			Name:       fmt.Sprintf("%s (Split 1)", largest.Name),
			Type:       types.PartitionTypeAdaptive,
			Column:     largest.Column,
			StartValue: largest.StartValue,
			EndValue:   midValue,
			Status:     types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partitioning_strategy": "adaptive_split",
				"actual_rows":           halfRows,
				"original_partition":    largest.ID,
			},
			CreatedAt: time.Now(),
		}

		partition2 := &types.Partition{
			ID:         fmt.Sprintf("%s_split_2", largest.ID),
			Name:       fmt.Sprintf("%s (Split 2)", largest.Name),
			Type:       types.PartitionTypeAdaptive,
			Column:     largest.Column,
			StartValue: midValue,
			EndValue:   largest.EndValue,
			Status:     types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partitioning_strategy": "adaptive_split",
				"actual_rows":           rows - halfRows,
				"original_partition":    largest.ID,
			},
			CreatedAt: time.Now(),
		}

		split = append(split, partition1, partition2)
	}

	return split[:minPartitions]
}

// calculateMidValue calculates the midpoint between two values
func (s *AdaptivePartitioningStrategy) calculateMidValue(start, end interface{}) interface{} {
	// For numeric values, try to calculate the actual midpoint
	if startNum, ok := start.(float64); ok {
		if endNum, ok := end.(float64); ok {
			return (startNum + endNum) / 2
		}
	}

	if startNum, ok := start.(int64); ok {
		if endNum, ok := end.(int64); ok {
			return (startNum + endNum) / 2
		}
	}

	// Fallback: return the start value
	return start
}
