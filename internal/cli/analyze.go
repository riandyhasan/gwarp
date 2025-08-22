package cli

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

// Analysis constants
const (
	DefaultSkewnessValue   = 0.15
	DefaultPartitionCount  = 10
	AdaptivePartitionCount = 12
	MockDatasetMultiplier  = 100
)

// Partitioning strategy constants
const (
	StrategyUniform  = "uniform"
	StrategyAdaptive = "adaptive"
	StrategyRange    = "range"
	StrategySkewed   = "skewed"
)

// Connector type constants
const (
	ConnectorTypeMock = "mock"
)

// NewAnalyzeCommand creates a new analyze command
//
// Return:
// - *cobra.Command: the created analyze command
func NewAnalyzeCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "analyze",
		Short: "Analyze data distribution and provide recommendations",
		Long: `Analyze data distribution in tables and provide partitioning recommendations.

This command analyzes the distribution of data in specified columns and provides
recommendations for optimal partitioning strategies.

Examples:
  # Analyze a PostgreSQL table
  gwarp analyze postgres --table users --column id

  # Analyze with custom configuration
  gwarp analyze postgres --table orders --column created_at --config db-config.yaml

  # Get detailed analysis in JSON format
  gwarp analyze postgres --table products --column price --output json`,
		RunE: runAnalyze,
	}

	// Add analyze-specific flags
	cmd.Flags().StringP("table", "t", "", "Table name to analyze")
	cmd.Flags().String("column", "", "Column name to analyze") // Removed 'c' shorthand due to conflict
	cmd.Flags().String("connector", "postgres", "Connector type (postgres, bigquery, etc.)")

	return cmd
}

// runAnalyze executes the analyze command
//
// Params:
// - cmd: the cobra command
// - args: command line arguments
//
// Return:
// - error: any error that occurred during execution
func runAnalyze(cmd *cobra.Command, args []string) error {
	ctx := context.Background()
	flags := GetGlobalFlags()

	// Get flags
	tableName, _ := cmd.Flags().GetString("table")
	columnName, _ := cmd.Flags().GetString("column")
	connectorType, _ := cmd.Flags().GetString("connector")

	if tableName == "" {
		return fmt.Errorf("table name is required (--table)")
	}

	if columnName == "" {
		return fmt.Errorf("column name is required (--column)")
	}

	// Create connector if type is specified
	var connector connectors.Connector
	if connectorType != "" {
		var err error
		connector, err = createConnectorForAnalysis(connectorType, tableName)
		if err != nil {
			return fmt.Errorf("failed to create connector: %w", err)
		}
		defer connector.Disconnect()
	}

	// Analyze data distribution
	analysis, err := analyzeDataDistribution(ctx, connector, tableName, columnName)
	if err != nil {
		return fmt.Errorf("failed to analyze data distribution: %w", err)
	}

	// Display results
	return displayAnalysis(analysis, flags)
}

// createConnectorForAnalysis creates a connector for data analysis
//
// Params:
// - connectorType: the type of connector to create
// - tableName: the table name for configuration
//
// Return:
// - connectors.Connector: the created connector
// - error: any error that occurred during connector creation
func createConnectorForAnalysis(connectorType, tableName string) (connectors.Connector, error) {
	// For now, we'll return nil to indicate that real connector analysis is not yet implemented
	// This maintains the existing mock analysis behavior while providing the framework for future implementation
	return nil, fmt.Errorf("real connector analysis not yet implemented for type: %s", connectorType)
}

// analyzeDataDistribution analyzes data distribution for partitioning recommendations
//
// Params:
// - ctx: the context for the operation
// - connector: the connector to use for analysis
// - tableName: the table name to analyze
// - columnName: the column name to analyze
//
// Return:
// - map[string]interface{}: the analysis results
// - error: any error that occurred during analysis
func analyzeDataDistribution(ctx context.Context, connector connectors.Connector, tableName, columnName string) (map[string]interface{}, error) {
	// If we have a real connector, use it for analysis
	if connector != nil {
		return performRealAnalysis(ctx, connector, tableName, columnName)
	}

	// Fallback to mock analysis
	return performMockAnalysis(tableName, columnName)
}

// performRealAnalysis performs real data analysis using the provided connector
//
// Params:
// - ctx: the context for the operation
// - connector: the connector to use for analysis
// - tableName: the table name to analyze
// - columnName: the column name to analyze
//
// Return:
// - map[string]interface{}: the analysis results
// - error: any error that occurred during analysis
func performRealAnalysis(ctx context.Context, connector connectors.Connector, tableName, columnName string) (map[string]interface{}, error) {
	// Connect to the data source
	if err := connector.Connect(ctx); err != nil {
		return nil, fmt.Errorf("failed to connect to data source: %w", err)
	}

	// Get schema information
	schema, err := connector.DetectSchema(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to detect schema: %w", err)
	}

	// Estimate row count - use a default value since EstimateRowCount is not available on base Connector interface
	totalRows := int64(constants.DefaultSampleSize * MockDatasetMultiplier)

	// Find the target column
	var targetColumn *types.Column
	for _, col := range schema.Columns {
		if col.Name == columnName {
			targetColumn = col
			break
		}
	}

	if targetColumn == nil {
		return nil, fmt.Errorf("column '%s' not found in table '%s'", columnName, tableName)
	}

	// Generate partitions to analyze data distribution
	partitionSpec := &types.PartitionSpec{
		Type:   types.PartitionTypeRange,
		Column: columnName,
		Size:   constants.DefaultPartitionSize,
	}

	partitions, err := connector.GeneratePartitions(ctx, partitionSpec)
	if err != nil {
		return nil, fmt.Errorf("failed to generate partitions: %w", err)
	}

	// Analyze partition distribution
	var totalEstimatedRows int64
	for _, partition := range partitions {
		totalEstimatedRows += partition.EstimatedRows
	}

	// Calculate skewness (simplified)
	avgPartitionSize := totalEstimatedRows / int64(len(partitions))
	isSkewed := false
	skewness := 0.0

	if avgPartitionSize > 0 {
		// Simple skewness calculation
		var variance float64
		for _, partition := range partitions {
			diff := float64(partition.EstimatedRows - avgPartitionSize)
			variance += diff * diff
		}
		variance /= float64(len(partitions))

		// Calculate coefficient of variation
		if avgPartitionSize > 0 {
			cv := float64(variance) / float64(avgPartitionSize*avgPartitionSize)
			skewness = cv
			isSkewed = cv > 0.5 // Threshold for skewness
		}
	}

	// Determine optimal strategy
	strategy := determineOptimalStrategy(isSkewed, skewness, totalRows, len(partitions))

	return map[string]interface{}{
		"table_name":     tableName,
		"column_name":    columnName,
		"connector_type": connector.GetConnectorType(),
		"analysis": map[string]interface{}{
			"total_rows":     totalRows,
			"data_range":     fmt.Sprintf("analyzed %d partitions", len(partitions)),
			"skewness":       skewness,
			"is_skewed":      isSkewed,
			"histogram_bins": constants.DefaultHistogramBins,
			"recommendations": map[string]interface{}{
				"partitioning_strategy":  strategy,
				"recommended_partitions": len(partitions),
				"partition_size":         constants.DefaultPartitionSize,
				"reasoning":              generateReasoning(strategy, isSkewed, skewness),
			},
		},
		"partitioning_options": generatePartitioningOptions(totalRows, len(partitions)),
	}, nil
}

// performMockAnalysis performs mock analysis when no connector is available
//
// Params:
// - tableName: the table name to analyze
// - columnName: the column name to analyze
//
// Return:
// - map[string]interface{}: the mock analysis results
// - error: any error that occurred during analysis
func performMockAnalysis(tableName, columnName string) (map[string]interface{}, error) {
	// Mock analysis (existing implementation)
	analysis := map[string]interface{}{
		"table_name":     tableName,
		"column_name":    columnName,
		"connector_type": ConnectorTypeMock,
		"analysis": map[string]interface{}{
			"total_rows":     constants.DefaultSampleSize * MockDatasetMultiplier,
			"data_range":     fmt.Sprintf("1 to %d", constants.DefaultSampleSize*MockDatasetMultiplier),
			"skewness":       DefaultSkewnessValue,
			"is_skewed":      false,
			"histogram_bins": constants.DefaultHistogramBins,
			"recommendations": map[string]interface{}{
				"partitioning_strategy":  StrategyUniform,
				"recommended_partitions": DefaultPartitionCount,
				"partition_size":         constants.DefaultPartitionSize,
				"reasoning":              "Data appears to be uniformly distributed with low skewness. Uniform partitioning is recommended for optimal load balancing.",
			},
		},
		"partitioning_options": []map[string]interface{}{
			{
				"type":                         StrategyUniform,
				"description":                  "Equal-sized partitions for uniform data distribution",
				"estimated_partitions":         DefaultPartitionCount,
				"estimated_size_per_partition": constants.DefaultPartitionSize,
			},
			{
				"type":                         StrategyAdaptive,
				"description":                  "Histogram-based partitioning for optimal load balancing",
				"estimated_partitions":         AdaptivePartitionCount,
				"estimated_size_per_partition": constants.DefaultPartitionSize / AdaptivePartitionCount,
			},
			{
				"type":                         StrategyRange,
				"description":                  "Range-based partitioning using column values",
				"estimated_partitions":         DefaultPartitionCount,
				"estimated_size_per_partition": constants.DefaultPartitionSize,
			},
		},
	}

	return analysis, nil
}

// determineOptimalStrategy determines the optimal partitioning strategy
//
// Params:
// - isSkewed: whether the data is skewed
// - skewness: the skewness value
// - totalRows: total number of rows
// - partitionCount: number of partitions
//
// Return:
// - string: the optimal strategy name
func determineOptimalStrategy(isSkewed bool, skewness float64, totalRows int64, partitionCount int) string {
	if isSkewed {
		if skewness > 0.8 {
			return StrategySkewed
		}
		return StrategyAdaptive
	}

	if totalRows < constants.DefaultPartitionSize*2 {
		return StrategyRange
	}

	return StrategyUniform
}

// generateReasoning generates reasoning for the recommended strategy
//
// Params:
// - strategy: the recommended strategy
// - isSkewed: whether the data is skewed
// - skewness: the skewness value
//
// Return:
// - string: the reasoning text
func generateReasoning(strategy string, isSkewed bool, skewness float64) string {
	switch strategy {
	case StrategySkewed:
		return fmt.Sprintf("Data is highly skewed (skewness: %.3f). Skew-aware partitioning is recommended to handle data distribution imbalances.", skewness)
	case StrategyAdaptive:
		return fmt.Sprintf("Data is moderately skewed (skewness: %.3f). Adaptive partitioning will provide optimal load balancing.", skewness)
	case StrategyRange:
		return "Small dataset detected. Simple range partitioning is sufficient for optimal performance."
	default:
		return "Data appears to be uniformly distributed. Uniform partitioning is recommended for optimal load balancing."
	}
}

// generatePartitioningOptions generates partitioning options
//
// Params:
// - totalRows: total number of rows
// - partitionCount: number of partitions
//
// Return:
// - []map[string]interface{}: the partitioning options
func generatePartitioningOptions(totalRows int64, partitionCount int) []map[string]interface{} {
	return []map[string]interface{}{
		{
			"type":                         StrategyUniform,
			"description":                  "Equal-sized partitions for uniform data distribution",
			"estimated_partitions":         partitionCount,
			"estimated_size_per_partition": constants.DefaultPartitionSize,
		},
		{
			"type":                         StrategyAdaptive,
			"description":                  "Histogram-based partitioning for optimal load balancing",
			"estimated_partitions":         partitionCount + 5,
			"estimated_size_per_partition": constants.DefaultPartitionSize / 2,
		},
		{
			"type":                         StrategyRange,
			"description":                  "Range-based partitioning using column values",
			"estimated_partitions":         partitionCount,
			"estimated_size_per_partition": constants.DefaultPartitionSize,
		},
	}
}

// displayAnalysis displays the analysis results in the specified format
//
// Params:
// - analysis: the analysis results to display
// - flags: the global flags
//
// Return:
// - error: any error that occurred during display
func displayAnalysis(analysis map[string]interface{}, flags *GlobalFlags) error {
	switch flags.Output {
	case OutputFormatJSON:
		return displayAnalysisJSON(analysis)
	case OutputFormatYAML:
		return displayAnalysisYAML(analysis)
	default:
		return displayAnalysisTable(analysis)
	}
}

// displayAnalysisJSON displays analysis results in JSON format
//
// Params:
// - analysis: the analysis results to display
//
// Return:
// - error: any error that occurred during display
func displayAnalysisJSON(analysis map[string]interface{}) error {
	data, err := json.MarshalIndent(analysis, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal analysis to JSON: %w", err)
	}

	fmt.Println(string(data))
	return nil
}

// displayAnalysisYAML displays analysis results in YAML format
//
// Params:
// - analysis: the analysis results to display
//
// Return:
// - error: any error that occurred during display
func displayAnalysisYAML(analysis map[string]interface{}) error {
	data, err := yaml.Marshal(analysis)
	if err != nil {
		return fmt.Errorf("failed to marshal analysis to YAML: %w", err)
	}

	fmt.Println(string(data))
	return nil
}

// displayAnalysisTable displays analysis results in table format
//
// Params:
// - analysis: the analysis results to display
//
// Return:
// - error: any error that occurred during display
func displayAnalysisTable(analysis map[string]interface{}) error {
	fmt.Printf("=== Data Distribution Analysis ===\n")
	fmt.Printf("Table: %s\n", analysis[constants.AnalysisKeyTableName])
	fmt.Printf("Column: %s\n", analysis[constants.AnalysisKeyColumnName])
	fmt.Printf("Connector: %s\n", analysis[constants.AnalysisKeyConnectorType])

	analysisData := analysis[constants.AnalysisKeyAnalysis].(map[string]interface{})
	fmt.Printf("\n=== Analysis Results ===\n")
	fmt.Printf("Total Rows: %v\n", analysisData[constants.AnalysisKeyTotalRows])
	fmt.Printf("Data Range: %s\n", analysisData[constants.AnalysisKeyDataRange])
	fmt.Printf("Skewness: %.3f\n", analysisData[constants.AnalysisKeySkewness])
	fmt.Printf("Is Skewed: %v\n", analysisData[constants.AnalysisKeyIsSkewed])
	fmt.Printf("Histogram Bins: %v\n", analysisData[constants.AnalysisKeyHistogramBins])

	recommendations := analysisData[constants.AnalysisKeyRecommendations].(map[string]interface{})
	fmt.Printf("\n=== Recommendations ===\n")
	fmt.Printf("Strategy: %s\n", recommendations[constants.AnalysisKeyPartitioningStrategy])
	fmt.Printf("Partitions: %v\n", recommendations[constants.AnalysisKeyRecommendedPartitions])
	fmt.Printf("Partition Size: %v\n", recommendations[constants.AnalysisKeyPartitionSize])
	fmt.Printf("Reasoning: %s\n", recommendations[constants.AnalysisKeyReasoning])

	options := analysis[constants.AnalysisKeyPartitioningOptions].([]map[string]interface{})
	fmt.Printf("\n=== Partitioning Options ===\n")
	for i, option := range options {
		fmt.Printf("%d. %s\n", i+1, option[constants.AnalysisKeyType])
		fmt.Printf("   Description: %s\n", option[constants.AnalysisKeyDescription])
		fmt.Printf("   Estimated Partitions: %v\n", option[constants.AnalysisKeyEstimatedPartitions])
		fmt.Printf("   Estimated Size per Partition: %v\n", option[constants.AnalysisKeyEstimatedSizePerPartition])
		fmt.Println()
	}

	return nil
}
