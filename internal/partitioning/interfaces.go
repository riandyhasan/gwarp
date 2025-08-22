package partitioning

import (
	"context"
	"fmt"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// PartitioningStrategy defines the interface for partitioning strategies
type PartitioningStrategy interface {
	// GeneratePartitions creates partitions based on the strategy
	GeneratePartitions(ctx context.Context, spec *types.PartitionSpec) ([]*types.Partition, error)

	// GetStrategyName returns the name of the strategy
	GetStrategyName() string

	// ValidateSpec validates the partition specification
	ValidateSpec(spec *types.PartitionSpec) error

	// EstimatePartitionCount estimates the number of partitions that will be created
	EstimatePartitionCount(ctx context.Context, spec *types.PartitionSpec) (int, error)
}

// DataAnalyzer analyzes data distribution for optimal partitioning
type DataAnalyzer interface {
	// AnalyzeDistribution analyzes the distribution of data in a column
	AnalyzeDistribution(ctx context.Context, tableName, column string) (*DataDistribution, error)

	// GetOptimalPartitionSize calculates the optimal partition size based on data characteristics
	GetOptimalPartitionSize(ctx context.Context, tableName string) (int64, error)

	// DetectSkewness detects if data is skewed
	DetectSkewness(ctx context.Context, tableName, column string) (bool, float64, error)
}

// DataDistribution represents the distribution characteristics of data
type DataDistribution struct {
	Column         string                 `json:"column"`
	TotalRows      int64                  `json:"total_rows"`
	MinValue       interface{}            `json:"min_value"`
	MaxValue       interface{}            `json:"max_value"`
	DistinctValues int64                  `json:"distinct_values"`
	NullCount      int64                  `json:"null_count"`
	Skewness       float64                `json:"skewness"`
	IsSkewed       bool                   `json:"is_skewed"`
	Histogram      []HistogramBin         `json:"histogram,omitempty"`
	Percentiles    map[string]interface{} `json:"percentiles,omitempty"`
	Properties     map[string]interface{} `json:"properties,omitempty"`
}

// HistogramBin represents a bin in a histogram
type HistogramBin struct {
	Range      string      `json:"range"`
	Count      int64       `json:"count"`
	Percentage float64     `json:"percentage"`
	StartValue interface{} `json:"start_value"`
	EndValue   interface{} `json:"end_value"`
}

// PartitioningOptimizer optimizes partitioning strategies
type PartitioningOptimizer interface {
	// OptimizePartitioning optimizes partitioning based on data characteristics
	OptimizePartitioning(ctx context.Context, spec *types.PartitionSpec, distribution *DataDistribution) (*types.PartitionSpec, error)

	// RecommendStrategy recommends the best partitioning strategy
	RecommendStrategy(ctx context.Context, tableName, column string) (string, map[string]interface{}, error)

	// ValidatePartitioning validates if partitioning is optimal
	ValidatePartitioning(ctx context.Context, partitions []*types.Partition) (bool, []string, error)
}

// PartitioningManager manages multiple partitioning strategies
type PartitioningManager struct {
	strategies map[string]PartitioningStrategy
	analyzer   DataAnalyzer
	optimizer  PartitioningOptimizer
}

// NewPartitioningManager creates a new partitioning manager
func NewPartitioningManager(analyzer DataAnalyzer, optimizer PartitioningOptimizer) *PartitioningManager {
	return &PartitioningManager{
		strategies: make(map[string]PartitioningStrategy),
		analyzer:   analyzer,
		optimizer:  optimizer,
	}
}

// RegisterStrategy registers a partitioning strategy
func (pm *PartitioningManager) RegisterStrategy(strategy PartitioningStrategy) {
	pm.strategies[strategy.GetStrategyName()] = strategy
}

// GetStrategy retrieves a partitioning strategy
func (pm *PartitioningManager) GetStrategy(name string) (PartitioningStrategy, bool) {
	strategy, exists := pm.strategies[name]
	return strategy, exists
}

// GeneratePartitions generates partitions using the specified strategy
func (pm *PartitioningManager) GeneratePartitions(ctx context.Context, spec *types.PartitionSpec) ([]*types.Partition, error) {
	strategy, exists := pm.GetStrategy(string(spec.Type))
	if !exists {
		return nil, fmt.Errorf("partitioning strategy not found: %s", spec.Type)
	}

	// Validate the specification
	if err := strategy.ValidateSpec(spec); err != nil {
		return nil, fmt.Errorf("invalid partition specification: %w", err)
	}

	// Optimize the specification if optimizer is available
	if pm.optimizer != nil && spec.Column != "" {
		// Note: TableName would need to be passed separately or added to PartitionSpec
		// For now, we'll skip optimization if table name is not available
		if tableName, ok := spec.Properties[constants.PartitionKeyTableName].(string); ok {
			distribution, err := pm.analyzer.AnalyzeDistribution(ctx, tableName, spec.Column)
			if err == nil {
				optimizedSpec, err := pm.optimizer.OptimizePartitioning(ctx, spec, distribution)
				if err == nil {
					spec = optimizedSpec
				}
			}
		}
	}

	return strategy.GeneratePartitions(ctx, spec)
}

// RecommendPartitioning recommends the best partitioning strategy
func (pm *PartitioningManager) RecommendPartitioning(ctx context.Context, tableName, column string) (string, map[string]interface{}, error) {
	if pm.optimizer == nil {
		return "", nil, fmt.Errorf("no optimizer available for recommendations")
	}

	return pm.optimizer.RecommendStrategy(ctx, tableName, column)
}

// AnalyzeDataDistribution analyzes data distribution for a column
func (pm *PartitioningManager) AnalyzeDataDistribution(ctx context.Context, tableName, column string) (*DataDistribution, error) {
	if pm.analyzer == nil {
		return nil, fmt.Errorf("no analyzer available for data distribution analysis")
	}

	return pm.analyzer.AnalyzeDistribution(ctx, tableName, column)
}

// ValidatePartitions validates if partitions are optimal
func (pm *PartitioningManager) ValidatePartitions(ctx context.Context, partitions []*types.Partition) (bool, []string, error) {
	if pm.optimizer == nil {
		return true, nil, nil // No validation if no optimizer
	}

	return pm.optimizer.ValidatePartitioning(ctx, partitions)
}

// GetAvailableStrategies returns the names of available strategies
func (pm *PartitioningManager) GetAvailableStrategies() []string {
	strategies := make([]string, 0, len(pm.strategies))
	for name := range pm.strategies {
		strategies = append(strategies, name)
	}
	return strategies
}
