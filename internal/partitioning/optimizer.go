package partitioning

import (
	"context"
	"fmt"
	"math"
	"strconv"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// PartitioningOptimizerImpl implements the PartitioningOptimizer interface
type PartitioningOptimizerImpl struct {
	analyzer DataAnalyzer
}

// NewPartitioningOptimizer creates a new partitioning optimizer
func NewPartitioningOptimizer(analyzer DataAnalyzer) *PartitioningOptimizerImpl {
	return &PartitioningOptimizerImpl{
		analyzer: analyzer,
	}
}

// OptimizePartitioning optimizes partitioning based on data characteristics
func (o *PartitioningOptimizerImpl) OptimizePartitioning(ctx context.Context, spec *types.PartitionSpec, distribution *DataDistribution) (*types.PartitionSpec, error) {
	if spec == nil {
		return nil, fmt.Errorf("partition specification is required")
	}

	if distribution == nil {
		return nil, fmt.Errorf("data distribution is required")
	}

	optimizedSpec := &types.PartitionSpec{
		Type:          spec.Type,
		Column:        spec.Column,
		Size:          spec.Size,
		SizeMB:        spec.SizeMB,
		TimeWindow:    spec.TimeWindow,
		HashBuckets:   spec.HashBuckets,
		CustomQuery:   spec.CustomQuery,
		MaxPartitions: spec.MaxPartitions,
		MinPartitions: spec.MinPartitions,
		Properties:    make(map[string]interface{}),
	}

	// Copy properties
	for k, v := range spec.Properties {
		optimizedSpec.Properties[k] = v
	}

	// Optimize based on data characteristics
	if distribution.IsSkewed {
		o.optimizeForSkewedData(optimizedSpec, distribution)
	} else {
		o.optimizeForUniformData(optimizedSpec, distribution)
	}

	// Optimize partition size
	o.optimizePartitionSize(optimizedSpec, distribution)

	// Optimize partition limits
	o.optimizePartitionLimits(optimizedSpec, distribution)

	return optimizedSpec, nil
}

// RecommendStrategy recommends the best partitioning strategy
func (o *PartitioningOptimizerImpl) RecommendStrategy(ctx context.Context, tableName, column string) (string, map[string]interface{}, error) {
	if o.analyzer == nil {
		return "range", map[string]interface{}{
			"reason": "no analyzer available, using default range partitioning",
		}, nil
	}

	distribution, err := o.analyzer.AnalyzeDistribution(ctx, tableName, column)
	if err != nil {
		return "range", map[string]interface{}{
			"reason": fmt.Sprintf("failed to analyze distribution: %v", err),
		}, nil
	}

	recommendation := map[string]interface{}{
		"table_name":      tableName,
		"column":          column,
		"total_rows":      distribution.TotalRows,
		"distinct_values": distribution.DistinctValues,
		"skewness":        distribution.Skewness,
		"is_skewed":       distribution.IsSkewed,
		"null_count":      distribution.NullCount,
	}

	// Determine optimal strategy based on data characteristics
	strategy, reasoning := o.determineOptimalStrategy(distribution)
	recommendation[constants.RecommendationKeyRecommendedStrategy] = strategy
	recommendation[constants.RecommendationKeyReasoning] = reasoning

	// Add size recommendations
	sizeRecommendations := o.recommendPartitionSize(distribution)
	recommendation[constants.RecommendationKeySizeRecommendations] = sizeRecommendations

	// Add partition count recommendations
	countRecommendations := o.recommendPartitionCount(distribution)
	recommendation[constants.RecommendationKeyCountRecommendations] = countRecommendations

	return strategy, recommendation, nil
}

// ValidatePartitioning validates if partitioning is optimal
func (o *PartitioningOptimizerImpl) ValidatePartitioning(ctx context.Context, partitions []*types.Partition) (bool, []string, error) {
	if len(partitions) == 0 {
		return false, []string{"no partitions provided"}, nil
	}

	var issues []string
	var totalRows int64
	var maxRows int64
	var minRows int64 = math.MaxInt64

	// Analyze partition distribution
	for i, partition := range partitions {
		rows, ok := partition.Properties[constants.PartitionKeyEstimatedRows].(int64)
		if !ok {
			rows, ok = partition.Properties[constants.PartitionKeyActualRows].(int64)
		}
		if ok {
			totalRows += rows
			if rows > maxRows {
				maxRows = rows
			}
			if rows < minRows {
				minRows = rows
			}
		}

		// Check for very small partitions
		if rows > 0 && rows < constants.MinPartitionSize {
			issues = append(issues, fmt.Sprintf("partition %d (%s) is very small (%d rows)", i, partition.ID, rows))
		}
	}

	// Check for size imbalance
	if maxRows > 0 && minRows > 0 {
		imbalanceRatio := float64(maxRows) / float64(minRows)
		if imbalanceRatio > 10 {
			issues = append(issues, fmt.Sprintf("significant size imbalance detected (ratio: %.2f)", imbalanceRatio))
		}
	}

	// Check partition count
	if len(partitions) < 2 {
		issues = append(issues, "too few partitions for parallel processing")
	} else if len(partitions) > constants.MaxPartitions {
		issues = append(issues, "too many partitions may cause overhead")
	}

	// Check for overlapping partitions
	overlaps := o.detectOverlappingPartitions(partitions)
	if len(overlaps) > 0 {
		issues = append(issues, fmt.Sprintf("detected %d overlapping partitions", len(overlaps)))
	}

	isOptimal := len(issues) == 0
	return isOptimal, issues, nil
}

// optimizeForSkewedData optimizes partitioning for skewed data
func (o *PartitioningOptimizerImpl) optimizeForSkewedData(spec *types.PartitionSpec, distribution *DataDistribution) {
	// For skewed data, use adaptive or skewed partitioning
	if spec.Type == types.PartitionTypeRange {
		spec.Type = types.PartitionTypeAdaptive
	}

	// Reduce partition size for skewed data to better distribute load
	if spec.Size > 0 {
		spec.Size = int64(float64(spec.Size) * 0.7) // Reduce by 30%
	}

	// Increase minimum partitions for better load balancing
	if spec.MinPartitions == 0 {
		spec.MinPartitions = 10
	}

	spec.Properties[constants.OptimizationKeyOptimizedForSkew] = true
	spec.Properties[constants.OptimizationKeySkewnessFactor] = distribution.Skewness
}

// optimizeForUniformData optimizes partitioning for uniform data
func (o *PartitioningOptimizerImpl) optimizeForUniformData(spec *types.PartitionSpec, distribution *DataDistribution) {
	// For uniform data, range partitioning is usually optimal
	if spec.Type == types.PartitionTypeAdaptive || spec.Type == types.PartitionTypeSkewed {
		spec.Type = types.PartitionTypeRange
	}

	// Can use larger partition sizes for uniform data
	if spec.Size > 0 {
		spec.Size = int64(float64(spec.Size) * 1.2) // Increase by 20%
	}

	spec.Properties[constants.OptimizationKeyOptimizedForUniform] = true
	spec.Properties[constants.OptimizationKeyUniformityFactor] = 1.0 - distribution.Skewness
}

// optimizePartitionSize optimizes the partition size
func (o *PartitioningOptimizerImpl) optimizePartitionSize(spec *types.PartitionSpec, distribution *DataDistribution) {
	if spec.Size <= 0 && spec.SizeMB <= 0 {
		// Calculate optimal size based on data characteristics
		optimalSize := o.calculateOptimalPartitionSize(distribution)
		spec.Size = optimalSize
		spec.Properties[constants.OptimizationKeyCalculatedOptimalSize] = optimalSize
	}
}

// optimizePartitionLimits optimizes partition count limits
func (o *PartitioningOptimizerImpl) optimizePartitionLimits(spec *types.PartitionSpec, distribution *DataDistribution) {
	totalRows := distribution.TotalRows
	optimalSize := spec.Size
	if optimalSize <= 0 {
		optimalSize = o.calculateOptimalPartitionSize(distribution)
	}

	// Calculate optimal partition count
	optimalCount := int(math.Ceil(float64(totalRows) / float64(optimalSize)))

	// Set reasonable limits if not specified
	if spec.MaxPartitions == 0 {
		spec.MaxPartitions = optimalCount * 2
	}

	if spec.MinPartitions == 0 {
		spec.MinPartitions = int(math.Max(2, float64(optimalCount)/2))
	}

	spec.Properties[constants.OptimizationKeyOptimalPartitionCount] = optimalCount
}

// determineOptimalStrategy determines the optimal partitioning strategy
func (o *PartitioningOptimizerImpl) determineOptimalStrategy(distribution *DataDistribution) (string, string) {
	if distribution.IsSkewed {
		if distribution.Skewness > 0.8 {
			return "skewed", "data is highly skewed, use skew-aware partitioning"
		}
		return "adaptive", "data is moderately skewed, use adaptive partitioning"
	}

	if distribution.DistinctValues < constants.MinSampleSize {
		return "list", "low cardinality data, list partitioning is optimal"
	}

	if distribution.TotalRows < constants.DefaultPartitionSize*2 {
		return "range", "small dataset, simple range partitioning is sufficient"
	}

	return "range", "uniform data distribution, range partitioning is optimal"
}

// recommendPartitionSize recommends optimal partition sizes
func (o *PartitioningOptimizerImpl) recommendPartitionSize(distribution *DataDistribution) map[string]interface{} {
	recommendations := make(map[string]interface{})

	// Calculate optimal size based on data characteristics
	optimalSize := o.calculateOptimalPartitionSize(distribution)
	recommendations[constants.RecommendationKeyOptimalRowsPerPartition] = optimalSize

	// Size recommendations for different scenarios
	recommendations[constants.RecommendationKeySmallPartitions] = optimalSize / 2
	recommendations[constants.RecommendationKeyLargePartitions] = optimalSize * 2

	// Memory-based recommendations
	avgRowSize := float64(constants.DefaultRecordSizeKB * constants.BytesPerKB) // Assume default record size per row
	recommendations[constants.RecommendationKeyOptimalMBPerPartition] = float64(optimalSize) * avgRowSize / constants.BytesPerMB

	return recommendations
}

// recommendPartitionCount recommends optimal partition counts
func (o *PartitioningOptimizerImpl) recommendPartitionCount(distribution *DataDistribution) map[string]interface{} {
	recommendations := make(map[string]interface{})

	optimalSize := o.calculateOptimalPartitionSize(distribution)
	optimalCount := int(math.Ceil(float64(distribution.TotalRows) / float64(optimalSize)))

	recommendations[constants.RecommendationKeyOptimalCount] = optimalCount
	recommendations[constants.RecommendationKeyMinimumCount] = int(math.Max(2, float64(optimalCount)/2))
	recommendations[constants.RecommendationKeyMaximumCount] = optimalCount * 2

	return recommendations
}

// calculateOptimalPartitionSize calculates the optimal partition size
func (o *PartitioningOptimizerImpl) calculateOptimalPartitionSize(distribution *DataDistribution) int64 {
	totalRows := distribution.TotalRows

	// Base optimal size calculation
	optimalSize := int64(math.Sqrt(float64(totalRows)))

	// Adjust based on data characteristics
	if distribution.IsSkewed {
		// Smaller partitions for skewed data
		optimalSize = int64(float64(optimalSize) * 0.7)
	}

	// Ensure reasonable bounds
	if optimalSize < constants.MinPartitionSize {
		optimalSize = constants.MinPartitionSize
	}
	if optimalSize > constants.MaxPartitionSize {
		optimalSize = constants.MaxPartitionSize
	}

	return optimalSize
}

// detectOverlappingPartitions detects overlapping partitions
func (o *PartitioningOptimizerImpl) detectOverlappingPartitions(partitions []*types.Partition) []string {
	var overlaps []string

	for i := 0; i < len(partitions); i++ {
		for j := i + 1; j < len(partitions); j++ {
			if o.partitionsOverlap(partitions[i], partitions[j]) {
				overlaps = append(overlaps, fmt.Sprintf("partitions %s and %s overlap", partitions[i].ID, partitions[j].ID))
			}
		}
	}

	return overlaps
}

// partitionsOverlap checks if two partitions overlap
func (o *PartitioningOptimizerImpl) partitionsOverlap(p1, p2 *types.Partition) bool {
	if p1.StartValue == nil || p1.EndValue == nil || p2.StartValue == nil || p2.EndValue == nil {
		return false
	}

	// Convert to comparable values
	start1 := o.toComparable(p1.StartValue)
	end1 := o.toComparable(p1.EndValue)
	start2 := o.toComparable(p2.StartValue)
	end2 := o.toComparable(p2.EndValue)

	// Check for overlap
	return start1 < end2 && start2 < end1
}

// toComparable converts a value to a comparable float64
func (o *PartitioningOptimizerImpl) toComparable(value interface{}) float64 {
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

// hashString creates a simple hash of a string
func hashString(s string) int {
	h := 0
	for i := 0; i < len(s); i++ {
		h = 31*h + int(s[i])
	}
	return h
}
