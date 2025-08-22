package strategies

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/internal/partitioning"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// SkewedPartitioningStrategy implements skew-aware partitioning
type SkewedPartitioningStrategy struct {
	analyzer partitioning.DataAnalyzer
}

// NewSkewedPartitioningStrategy creates a new skewed partitioning strategy
func NewSkewedPartitioningStrategy(analyzer partitioning.DataAnalyzer) *SkewedPartitioningStrategy {
	return &SkewedPartitioningStrategy{
		analyzer: analyzer,
	}
}

// GetStrategyName returns the strategy name
func (s *SkewedPartitioningStrategy) GetStrategyName() string {
	return "skewed"
}

// ValidateSpec validates the partition specification
func (s *SkewedPartitioningStrategy) ValidateSpec(spec *types.PartitionSpec) error {
	if spec.Column == "" {
		return fmt.Errorf("column is required for skewed partitioning")
	}
	if spec.Size <= 0 && spec.SizeMB <= 0 {
		return fmt.Errorf("either size or size_mb must be specified for skewed partitioning")
	}
	return nil
}

// EstimatePartitionCount estimates the number of partitions
func (s *SkewedPartitioningStrategy) EstimatePartitionCount(ctx context.Context, spec *types.PartitionSpec) (int, error) {
	if s.analyzer == nil {
		// Fallback estimation for skewed data
		if spec.Size > 0 {
			return int(math.Ceil(float64(constants.DefaultEstimatedRows) / float64(spec.Size))), nil // Assume 1M rows
		}
		return constants.DefaultPartitionCount, nil // Default to 15 partitions for skewed data
	}

	tableName, ok := spec.Properties[constants.PartitionKeyTableName].(string)
	if !ok {
		return constants.DefaultPartitionCount, nil
	}

	distribution, err := s.analyzer.AnalyzeDistribution(ctx, tableName, spec.Column)
	if err != nil {
		return constants.DefaultPartitionCount, nil
	}

	// For skewed data, we typically need more partitions
	basePartitions := int(math.Ceil(float64(distribution.TotalRows) / float64(spec.Size)))
	skewFactor := constants.DefaultSkewFactor // Increase partitions for skewed data
	return int(math.Ceil(float64(basePartitions) * skewFactor)), nil
}

// GeneratePartitions creates skew-aware partitions
func (s *SkewedPartitioningStrategy) GeneratePartitions(ctx context.Context, spec *types.PartitionSpec) ([]*types.Partition, error) {
	if err := s.ValidateSpec(spec); err != nil {
		return nil, err
	}

	tableName, ok := spec.Properties[constants.PartitionKeyTableName].(string)
	if !ok {
		return nil, fmt.Errorf("table_name is required in properties for skewed partitioning")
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
		avgRowSize := float64(constants.DefaultRowSizeBytes) // Assume 1KB per row
		rowsPerMB := int64(constants.BytesPerMB / avgRowSize)
		targetRows = rowsPerMB * spec.SizeMB
	}

	// Generate partitions based on skew characteristics
	return s.generateSkewAwarePartitions(spec, distribution, targetRows)
}

// generateSkewAwarePartitions creates partitions that handle data skew
func (s *SkewedPartitioningStrategy) generateSkewAwarePartitions(spec *types.PartitionSpec, distribution *partitioning.DataDistribution, targetRows int64) ([]*types.Partition, error) {
	if distribution.IsSkewed {
		// Use histogram-based partitioning for skewed data
		return s.generateHistogramBasedPartitions(spec, distribution, targetRows)
	} else {
		// Use uniform partitioning for non-skewed data
		return s.generateUniformPartitions(spec, distribution, targetRows)
	}
}

// generateHistogramBasedPartitions creates partitions based on histogram for skewed data
func (s *SkewedPartitioningStrategy) generateHistogramBasedPartitions(spec *types.PartitionSpec, distribution *partitioning.DataDistribution, targetRows int64) ([]*types.Partition, error) {
	var partitions []*types.Partition
	partitionID := 0

	// Sort histogram bins by count (descending) to handle high-density areas first
	sort.Slice(distribution.Histogram, func(i, j int) bool {
		return distribution.Histogram[i].Count > distribution.Histogram[j].Count
	})

	for _, bin := range distribution.Histogram {
		if bin.Count == 0 {
			continue
		}

		// Calculate how many partitions we need for this bin
		numPartitions := int(math.Ceil(float64(bin.Count) / float64(targetRows)))
		if numPartitions < 1 {
			numPartitions = 1
		}

		// Create multiple partitions for high-density bins
		rangeSize := s.calculateRangeSize(bin.StartValue, bin.EndValue, numPartitions)

		for i := 0; i < numPartitions; i++ {
			startVal := s.calculateStartValue(bin.StartValue, rangeSize, i)
			endVal := s.calculateEndValue(bin.StartValue, rangeSize, i, numPartitions, bin.EndValue)

			// Estimate rows for this partition
			estimatedRows := bin.Count / int64(numPartitions)
			if i == numPartitions-1 {
				estimatedRows = bin.Count - (estimatedRows * int64(numPartitions-1))
			}

			partition := &types.Partition{
				ID:         fmt.Sprintf("skewed_%d", partitionID),
				Name:       fmt.Sprintf("Skewed Partition %d", partitionID),
				Type:       types.PartitionTypeSkewed,
				Column:     spec.Column,
				StartValue: startVal,
				EndValue:   endVal,
				Status:     types.PartitionStatusPending,
				Properties: map[string]interface{}{
					"partitioning_strategy": "skewed",
					"data_density":          bin.Count,
					"original_bin":          bin.Range,
					"estimated_rows":        estimatedRows,
					"skewness_factor":       distribution.Skewness,
				},
				CreatedAt: time.Now(),
			}

			partitions = append(partitions, partition)
			partitionID++
		}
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

// generateUniformPartitions creates uniform partitions for non-skewed data
func (s *SkewedPartitioningStrategy) generateUniformPartitions(spec *types.PartitionSpec, distribution *partitioning.DataDistribution, targetRows int64) ([]*types.Partition, error) {
	var partitions []*types.Partition

	numPartitions := int(math.Ceil(float64(distribution.TotalRows) / float64(targetRows)))
	rangeSize := s.calculateRangeSize(distribution.MinValue, distribution.MaxValue, numPartitions)

	for i := 0; i < numPartitions; i++ {
		startVal := s.calculateStartValue(distribution.MinValue, rangeSize, i)
		endVal := s.calculateEndValue(distribution.MinValue, rangeSize, i, numPartitions, distribution.MaxValue)

		partition := &types.Partition{
			ID:         fmt.Sprintf("skewed_uniform_%d", i),
			Name:       fmt.Sprintf("Skewed Uniform Partition %d", i),
			Type:       types.PartitionTypeSkewed,
			Column:     spec.Column,
			StartValue: startVal,
			EndValue:   endVal,
			Status:     types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partitioning_strategy": "skewed_uniform",
				"expected_rows":         targetRows,
				"skewness_factor":       distribution.Skewness,
			},
			CreatedAt: time.Now(),
		}

		partitions = append(partitions, partition)
	}

	return partitions, nil
}

// calculateRangeSize calculates the size of each partition range
func (s *SkewedPartitioningStrategy) calculateRangeSize(min, max interface{}, numPartitions int) float64 {
	// Convert to float64 for calculation
	minVal := s.toFloat64(min)
	maxVal := s.toFloat64(max)

	if numPartitions <= 1 {
		return maxVal - minVal
	}

	return (maxVal - minVal) / float64(numPartitions)
}

// calculateStartValue calculates the start value for a partition
func (s *SkewedPartitioningStrategy) calculateStartValue(base interface{}, rangeSize float64, partitionIndex int) interface{} {
	baseVal := s.toFloat64(base)
	startVal := baseVal + float64(partitionIndex)*rangeSize

	// Convert back to original type if possible
	return s.convertToOriginalType(startVal, base)
}

// calculateEndValue calculates the end value for a partition
func (s *SkewedPartitioningStrategy) calculateEndValue(base interface{}, rangeSize float64, partitionIndex, numPartitions int, max interface{}) interface{} {
	if partitionIndex == numPartitions-1 {
		// Last partition gets the actual max value
		return max
	}

	baseVal := s.toFloat64(base)
	endVal := baseVal + float64(partitionIndex+1)*rangeSize

	// Convert back to original type if possible
	return s.convertToOriginalType(endVal, base)
}

// toFloat64 converts a value to float64
func (s *SkewedPartitioningStrategy) toFloat64(value interface{}) float64 {
	switch v := value.(type) {
	case float64:
		return v
	case float32:
		return float64(v)
	case int64:
		return float64(v)
	case int32:
		return float64(v)
	case int:
		return float64(v)
	case string:
		// Try to parse as number
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
		// Fallback: use hash of string
		return float64(hashString(v))
	default:
		// Fallback: use hash of string representation
		return float64(hashString(fmt.Sprintf("%v", v)))
	}
}

// convertToOriginalType converts a float64 back to the original type
func (s *SkewedPartitioningStrategy) convertToOriginalType(value float64, original interface{}) interface{} {
	switch original.(type) {
	case float64:
		return value
	case float32:
		return float32(value)
	case int64:
		return int64(value)
	case int32:
		return int32(value)
	case int:
		return int(value)
	default:
		return value
	}
}

// mergePartitions merges partitions to meet the maximum partition limit
func (s *SkewedPartitioningStrategy) mergePartitions(partitions []*types.Partition, maxPartitions int) []*types.Partition {
	if len(partitions) <= maxPartitions {
		return partitions
	}

	// Merge partitions by combining adjacent ones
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
func (s *SkewedPartitioningStrategy) mergePartitionRange(partitionRange []*types.Partition, newID int) *types.Partition {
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
		if rows, ok := p.Properties[constants.PartitionKeyEstimatedRows].(int64); ok {
			totalRows += rows
		}
	}

	return &types.Partition{
		ID:         fmt.Sprintf("skewed_merged_%d", newID),
		Name:       fmt.Sprintf("Merged Skewed Partition %d", newID),
		Type:       types.PartitionTypeSkewed,
		Column:     partitionRange[0].Column,
		StartValue: startValue,
		EndValue:   endValue,
		Status:     types.PartitionStatusPending,
		Properties: map[string]interface{}{
			"partitioning_strategy": "skewed_merged",
			"estimated_rows":        totalRows,
			"merged_partitions":     len(partitionRange),
		},
		CreatedAt: time.Now(),
	}
}

// splitPartitions splits partitions to meet the minimum partition limit
func (s *SkewedPartitioningStrategy) splitPartitions(partitions []*types.Partition, minPartitions int) []*types.Partition {
	if len(partitions) >= minPartitions {
		return partitions
	}

	// Simple splitting strategy: split the largest partitions
	split := make([]*types.Partition, 0, minPartitions)
	split = append(split, partitions...)

	// Sort partitions by estimated size to split the largest ones
	sort.Slice(split, func(i, j int) bool {
		rowsI, _ := split[i].Properties[constants.PartitionKeyEstimatedRows].(int64)
		rowsJ, _ := split[j].Properties[constants.PartitionKeyEstimatedRows].(int64)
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
		rows, _ := largest.Properties[constants.PartitionKeyEstimatedRows].(int64)
		halfRows := rows / 2

		partition1 := &types.Partition{
			ID:         fmt.Sprintf("%s_split_1", largest.ID),
			Name:       fmt.Sprintf("%s (Split 1)", largest.Name),
			Type:       types.PartitionTypeSkewed,
			Column:     largest.Column,
			StartValue: largest.StartValue,
			EndValue:   midValue,
			Status:     types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partitioning_strategy": "skewed_split",
				"estimated_rows":        halfRows,
				"original_partition":    largest.ID,
			},
			CreatedAt: time.Now(),
		}

		partition2 := &types.Partition{
			ID:         fmt.Sprintf("%s_split_2", largest.ID),
			Name:       fmt.Sprintf("%s (Split 2)", largest.Name),
			Type:       types.PartitionTypeSkewed,
			Column:     largest.Column,
			StartValue: midValue,
			EndValue:   largest.EndValue,
			Status:     types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partitioning_strategy": "skewed_split",
				"estimated_rows":        rows - halfRows,
				"original_partition":    largest.ID,
			},
			CreatedAt: time.Now(),
		}

		split = append(split, partition1, partition2)
	}

	return split[:minPartitions]
}

// calculateMidValue calculates the midpoint between two values
func (s *SkewedPartitioningStrategy) calculateMidValue(start, end interface{}) interface{} {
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

// hashString creates a simple hash of a string
func hashString(s string) int {
	h := 0
	for i := 0; i < len(s); i++ {
		h = 31*h + int(s[i])
	}
	return h
}
