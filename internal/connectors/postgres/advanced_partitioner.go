package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"sort"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	// Advanced partitioning constants
	MaxSampleSize        = constants.MaxSampleSize
	MinSampleSize        = constants.MinSampleSize
	DefaultHistogramBins = constants.DefaultHistogramBins
	SkewThreshold        = constants.DefaultSkewThreshold // 80% of data in top 20% of range
)

type DataDistribution struct {
	Column     string                 `json:"column"`
	MinValue   interface{}            `json:"min_value"`
	MaxValue   interface{}            `json:"max_value"`
	TotalRows  int64                  `json:"total_rows"`
	Histogram  []HistogramBin         `json:"histogram"`
	Skewness   float64                `json:"skewness"`
	IsSkewed   bool                   `json:"is_skewed"`
	Properties map[string]interface{} `json:"properties"`
}

type HistogramBin struct {
	Range      string      `json:"range"`
	Count      int64       `json:"count"`
	Percentage float64     `json:"percentage"`
	StartValue interface{} `json:"start_value"`
	EndValue   interface{} `json:"end_value"`
}

type AdvancedPartitioner struct {
	client   DatabaseClient
	detector SchemaDetector
}

func NewAdvancedPartitioner(client DatabaseClient, detector SchemaDetector) (*AdvancedPartitioner, error) {
	if client == nil {
		return nil, fmt.Errorf("database client is required")
	}
	if detector == nil {
		return nil, fmt.Errorf("schema detector is required")
	}

	return &AdvancedPartitioner{
		client:   client,
		detector: detector,
	}, nil
}

// AnalyzeDataDistribution analyzes the distribution of data in a column
func (ap *AdvancedPartitioner) AnalyzeDataDistribution(ctx context.Context, tableName, column string) (*DataDistribution, error) {
	if tableName == "" || column == "" {
		return nil, fmt.Errorf("table name and column are required")
	}

	// Get basic statistics
	minVal, maxVal, totalRows, err := ap.getColumnStats(ctx, tableName, column)
	if err != nil {
		return nil, fmt.Errorf("failed to get column stats: %w", err)
	}

	// Generate histogram
	histogram, err := ap.generateHistogram(ctx, tableName, column, minVal, maxVal, totalRows)
	if err != nil {
		return nil, fmt.Errorf("failed to generate histogram: %w", err)
	}

	// Calculate skewness
	skewness := ap.calculateSkewness(histogram)
	isSkewed := skewness > SkewThreshold

	distribution := &DataDistribution{
		Column:     column,
		MinValue:   minVal,
		MaxValue:   maxVal,
		TotalRows:  totalRows,
		Histogram:  histogram,
		Skewness:   skewness,
		IsSkewed:   isSkewed,
		Properties: make(map[string]interface{}),
	}

	// Add additional properties
	distribution.Properties[constants.DistributionKeyHistogramBins] = len(histogram)
	distribution.Properties[constants.DistributionKeyDataRange] = fmt.Sprintf("%v to %v", minVal, maxVal)

	return distribution, nil
}

// GenerateOptimalPartitions creates partitions based on data distribution analysis
func (ap *AdvancedPartitioner) GenerateOptimalPartitions(ctx context.Context, tableName string, spec *types.PartitionSpec) ([]*types.Partition, error) {
	if spec.Column == "" {
		return nil, fmt.Errorf("column is required for optimal partitioning")
	}

	// Analyze data distribution
	distribution, err := ap.AnalyzeDataDistribution(ctx, tableName, spec.Column)
	if err != nil {
		return nil, fmt.Errorf("failed to analyze data distribution: %w", err)
	}

	// Choose partitioning strategy based on data characteristics
	if distribution.IsSkewed {
		return ap.generateSkewedPartitions(ctx, tableName, spec, distribution)
	} else {
		return ap.generateUniformPartitions(ctx, tableName, spec, distribution)
	}
}

// GenerateAdaptivePartitions creates partitions that adapt to data distribution
func (ap *AdvancedPartitioner) GenerateAdaptivePartitions(ctx context.Context, tableName string, spec *types.PartitionSpec) ([]*types.Partition, error) {
	if spec.Column == "" {
		return nil, fmt.Errorf("column is required for adaptive partitioning")
	}

	distribution, err := ap.AnalyzeDataDistribution(ctx, tableName, spec.Column)
	if err != nil {
		return nil, fmt.Errorf("failed to analyze data distribution: %w", err)
	}

	// Use histogram to create partitions with roughly equal row counts
	return ap.generateHistogramBasedPartitions(ctx, tableName, spec, distribution)
}

func (ap *AdvancedPartitioner) getColumnStats(ctx context.Context, tableName, column string) (interface{}, interface{}, int64, error) {
	// Get min, max, and count
	query := fmt.Sprintf("SELECT MIN(%s), MAX(%s), COUNT(*) FROM %s", column, column, tableName)

	var minVal, maxVal sql.NullString
	var count sql.NullInt64

	err := ap.client.QueryRow(ctx, query).Scan(&minVal, &maxVal, &count)
	if err != nil {
		return nil, nil, 0, err
	}

	if !minVal.Valid || !maxVal.Valid || !count.Valid {
		return nil, nil, 0, fmt.Errorf("no data found in column %s", column)
	}

	return minVal.String, maxVal.String, count.Int64, nil
}

func (ap *AdvancedPartitioner) generateHistogram(ctx context.Context, tableName, column string, minVal, maxVal interface{}, totalRows int64) ([]HistogramBin, error) {
	// Create histogram bins
	numBins := DefaultHistogramBins
	if totalRows < int64(numBins) {
		numBins = int(totalRows)
	}

	// For simplicity, we'll use equal-width bins
	// In a real implementation, you might want to use equal-frequency bins
	query := fmt.Sprintf(`
		WITH bins AS (
			SELECT 
				%s as value,
				width_bucket(%s::numeric, %v::numeric, %v::numeric, %d) as bin
			FROM %s
			WHERE %s IS NOT NULL
		)
		SELECT 
			bin,
			COUNT(*) as count
		FROM bins
		GROUP BY bin
		ORDER BY bin
	`, column, column, minVal, maxVal, numBins, tableName, column)

	rows, err := ap.client.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var histogram []HistogramBin
	for rows.Next() {
		var bin int
		var count int64
		if err := rows.Scan(&bin, &count); err != nil {
			return nil, err
		}

		// Calculate bin range
		rangeSize := (maxVal.(float64) - minVal.(float64)) / float64(numBins)
		startValue := minVal.(float64) + float64(bin-1)*rangeSize
		endValue := minVal.(float64) + float64(bin)*rangeSize

		histogramBin := HistogramBin{
			Range:      fmt.Sprintf("%.2f - %.2f", startValue, endValue),
			Count:      count,
			Percentage: float64(count) / float64(totalRows) * 100,
			StartValue: startValue,
			EndValue:   endValue,
		}

		histogram = append(histogram, histogramBin)
	}

	return histogram, nil
}

func (ap *AdvancedPartitioner) calculateSkewness(histogram []HistogramBin) float64 {
	if len(histogram) == 0 {
		return 0
	}

	// Calculate skewness using the top 20% of bins
	topBins := len(histogram) / 5
	if topBins == 0 {
		topBins = 1
	}

	var topCount int64
	var totalCount int64

	for i, bin := range histogram {
		totalCount += bin.Count
		if i < topBins {
			topCount += bin.Count
		}
	}

	if totalCount == 0 {
		return 0
	}

	return float64(topCount) / float64(totalCount)
}

func (ap *AdvancedPartitioner) generateSkewedPartitions(ctx context.Context, tableName string, spec *types.PartitionSpec, distribution *DataDistribution) ([]*types.Partition, error) {
	// For skewed data, create smaller partitions in high-density areas
	var partitions []*types.Partition

	// Sort histogram by count (descending)
	sort.Slice(distribution.Histogram, func(i, j int) bool {
		return distribution.Histogram[i].Count > distribution.Histogram[j].Count
	})

	// Create partitions based on data density
	partitionID := 0
	for _, bin := range distribution.Histogram {
		if bin.Count == 0 {
			continue
		}

		// Create multiple partitions for high-density bins
		numPartitions := int(math.Ceil(float64(bin.Count) / float64(spec.Size)))
		if numPartitions < 1 {
			numPartitions = 1
		}

		rangeSize := (bin.EndValue.(float64) - bin.StartValue.(float64)) / float64(numPartitions)

		for i := 0; i < numPartitions; i++ {
			startVal := bin.StartValue.(float64) + float64(i)*rangeSize
			endVal := bin.StartValue.(float64) + float64(i+1)*rangeSize

			partition := &types.Partition{
				ID:         fmt.Sprintf("skewed_%d", partitionID),
				Name:       fmt.Sprintf("Skewed Partition %d", partitionID),
				Type:       types.PartitionTypeRange,
				Column:     spec.Column,
				StartValue: startVal,
				EndValue:   endVal,
				Status:     types.PartitionStatusPending,
				Properties: map[string]interface{}{
					"partitioning_strategy": "skewed",
					"data_density":          bin.Count,
					"original_bin":          bin.Range,
				},
			}

			partitions = append(partitions, partition)
			partitionID++
		}
	}

	return partitions, nil
}

func (ap *AdvancedPartitioner) generateUniformPartitions(ctx context.Context, tableName string, spec *types.PartitionSpec, distribution *DataDistribution) ([]*types.Partition, error) {
	// For uniform data, create equal-sized partitions
	partitionSize := spec.Size
	if partitionSize <= 0 {
		partitionSize = distribution.TotalRows / 10 // Default to 10 partitions
	}

	numPartitions := int(math.Ceil(float64(distribution.TotalRows) / float64(partitionSize)))
	rangeSize := (distribution.MaxValue.(float64) - distribution.MinValue.(float64)) / float64(numPartitions)

	var partitions []*types.Partition
	for i := 0; i < numPartitions; i++ {
		startVal := distribution.MinValue.(float64) + float64(i)*rangeSize
		endVal := distribution.MinValue.(float64) + float64(i+1)*rangeSize

		partition := &types.Partition{
			ID:         fmt.Sprintf("uniform_%d", i),
			Name:       fmt.Sprintf("Uniform Partition %d", i),
			Type:       types.PartitionTypeRange,
			Column:     spec.Column,
			StartValue: startVal,
			EndValue:   endVal,
			Status:     types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partitioning_strategy": "uniform",
				"expected_rows":         partitionSize,
			},
		}

		partitions = append(partitions, partition)
	}

	return partitions, nil
}

func (ap *AdvancedPartitioner) generateHistogramBasedPartitions(ctx context.Context, tableName string, spec *types.PartitionSpec, distribution *DataDistribution) ([]*types.Partition, error) {
	// Create partitions based on histogram to achieve roughly equal row counts
	targetRowsPerPartition := spec.Size
	if targetRowsPerPartition <= 0 {
		targetRowsPerPartition = distribution.TotalRows / 10
	}

	var partitions []*types.Partition
	partitionID := 0
	currentRows := int64(0)
	var currentStart interface{} = distribution.MinValue

	for _, bin := range distribution.Histogram {
		if currentRows+bin.Count > targetRowsPerPartition && currentRows > 0 {
			// Create partition
			partition := &types.Partition{
				ID:         fmt.Sprintf("adaptive_%d", partitionID),
				Name:       fmt.Sprintf("Adaptive Partition %d", partitionID),
				Type:       types.PartitionTypeRange,
				Column:     spec.Column,
				StartValue: currentStart,
				EndValue:   bin.StartValue,
				Status:     types.PartitionStatusPending,
				Properties: map[string]interface{}{
					"partitioning_strategy": "adaptive",
					"actual_rows":           currentRows,
					"target_rows":           targetRowsPerPartition,
				},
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
			Type:       types.PartitionTypeRange,
			Column:     spec.Column,
			StartValue: currentStart,
			EndValue:   distribution.MaxValue,
			Status:     types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partitioning_strategy": "adaptive",
				"actual_rows":           currentRows,
				"target_rows":           targetRowsPerPartition,
			},
		}

		partitions = append(partitions, partition)
	}

	return partitions, nil
}

// GetPartitioningRecommendation provides recommendations for optimal partitioning
func (ap *AdvancedPartitioner) GetPartitioningRecommendation(ctx context.Context, tableName, column string) (map[string]interface{}, error) {
	distribution, err := ap.AnalyzeDataDistribution(ctx, tableName, column)
	if err != nil {
		return nil, err
	}

	recommendation := map[string]interface{}{
		"column":           column,
		"total_rows":       distribution.TotalRows,
		"data_range":       fmt.Sprintf("%v to %v", distribution.MinValue, distribution.MaxValue),
		"skewness":         distribution.Skewness,
		"is_skewed":        distribution.IsSkewed,
		"recommended_type": "uniform",
		"reasoning":        "Data appears to be uniformly distributed",
	}

	if distribution.IsSkewed {
		recommendation[constants.RecommendationKeyRecommendedType] = "adaptive"
		recommendation[constants.RecommendationKeyReasoning] = "Data is skewed, use adaptive partitioning for better load balancing"
	}

	// Add size recommendations
	reasoning := recommendation[constants.RecommendationKeyReasoning].(string)
	if distribution.TotalRows < 10000 {
		recommendation[constants.RecommendationKeyRecommendedPartitions] = 1
		reasoning += ". Small dataset, single partition recommended."
	} else if distribution.TotalRows < 100000 {
		recommendation[constants.RecommendationKeyRecommendedPartitions] = 5
		reasoning += ". Medium dataset, 5 partitions recommended."
	} else {
		recommendation[constants.RecommendationKeyRecommendedPartitions] = 10
		reasoning += ". Large dataset, 10+ partitions recommended."
	}
	recommendation[constants.RecommendationKeyReasoning] = reasoning

	return recommendation, nil
}
