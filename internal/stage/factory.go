package stage

import (
	"context"
	"fmt"

	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/internal/transform"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	ErrorUnsupportedStageType    = "unsupported stage type"
	ErrorStageConfigInvalid      = "stage config is invalid"
	ErrorConnectorCreationFailed = "failed to create connector"
	ErrorConnectorNotFound       = "connector not found for type"
)

// DefaultStageFactory provides the default implementation of stage factory
type DefaultStageFactory struct{}

// NewStageFactory creates a new default stage factory
//
// Return:
// - *DefaultStageFactory: the created stage factory
func NewStageFactory() *DefaultStageFactory {
	return &DefaultStageFactory{}
}

// CreateStage creates a new stage based on the provided configuration
//
// Params:
// - config: the stage configuration
// - connectorRegistry: the connector registry for creating connectors
//
// Return:
// - Stage: the created stage
// - error: any error that occurred during creation
func (f *DefaultStageFactory) CreateStage(config *types.StageConfig, connectorRegistry connectors.Registry) (Stage, error) {
	if config == nil {
		return nil, fmt.Errorf(constants.ErrorConfigRequired)
	}

	if err := f.ValidateStageConfig(config); err != nil {
		return nil, err
	}

	switch config.Type {
	case "postgres", "bigquery", "csv", "kafka", "api", "restapi":
		return f.createConnectorStage(config, connectorRegistry)
	default:
		return nil, fmt.Errorf("%s: %s", ErrorUnsupportedStageType, config.Type)
	}
}

// GetSupportedTypes returns the list of supported stage types
//
// Return:
// - []string: list of supported stage types
func (f *DefaultStageFactory) GetSupportedTypes() []string {
	return []string{
		"postgres",
		"bigquery",
		"csv",
		"kafka",
		"api",
		"restapi",
	}
}

// ValidateStageConfig validates the stage configuration
//
// Params:
// - config: the stage configuration to validate
//
// Return:
// - error: any validation error
func (f *DefaultStageFactory) ValidateStageConfig(config *types.StageConfig) error {
	if config == nil {
		return fmt.Errorf(constants.ErrorConfigRequired)
	}

	if config.ID == "" {
		return fmt.Errorf("stage ID is required")
	}

	if config.Type == "" {
		return fmt.Errorf("stage type is required")
	}

	if config.Config == nil {
		return fmt.Errorf("stage config is required")
	}

	if !f.isSupportedType(config.Type) {
		return fmt.Errorf("%s: %s", ErrorUnsupportedStageType, config.Type)
	}

	return f.validateStageConnections(config)
}

// createConnectorStage creates a connector stage based on the determined role
//
// Params:
// - config: the stage configuration
// - connectorRegistry: the connector registry
//
// Return:
// - Stage: the created stage
// - error: any error that occurred during creation
func (f *DefaultStageFactory) createConnectorStage(config *types.StageConfig, connectorRegistry connectors.Registry) (Stage, error) {
	stageRole := f.determineStageRole(config)

	switch stageRole {
	case "source":
		return f.createSourceStage(config, connectorRegistry)
	case "sink":
		return f.createSinkStage(config, connectorRegistry)
	case "both":
		return f.createBidirectionalStage(config, connectorRegistry)
	default:
		return nil, fmt.Errorf("unable to determine stage role for %s", config.ID)
	}
}

// createSourceStage creates a source stage with the appropriate connector
//
// Params:
// - config: the stage configuration
// - connectorRegistry: the connector registry
//
// Return:
// - Stage: the created source stage
// - error: any error that occurred during creation
func (f *DefaultStageFactory) createSourceStage(config *types.StageConfig, connectorRegistry connectors.Registry) (Stage, error) {
	connector, err := connectorRegistry.CreateSourceConnector(config.Type, config.Config)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorConnectorCreationFailed, err)
	}

	stage := NewConnectorSourceStage(config.ID, config.Type, connector)
	return stage, nil
}

// createSinkStage creates a sink stage with the appropriate connector
//
// Params:
// - config: the stage configuration
// - connectorRegistry: the connector registry
//
// Return:
// - Stage: the created sink stage
// - error: any error that occurred during creation
func (f *DefaultStageFactory) createSinkStage(config *types.StageConfig, connectorRegistry connectors.Registry) (Stage, error) {
	connector, err := connectorRegistry.CreateSinkConnector(config.Type, config.Config)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorConnectorCreationFailed, err)
	}

	stage := NewConnectorSinkStage(config.ID, config.Type, connector)
	return stage, nil
}

// createBidirectionalStage creates a bidirectional stage with both source and sink connectors
//
// Params:
// - config: the stage configuration
// - connectorRegistry: the connector registry
//
// Return:
// - Stage: the created bidirectional stage
// - error: any error that occurred during creation
func (f *DefaultStageFactory) createBidirectionalStage(config *types.StageConfig, connectorRegistry connectors.Registry) (Stage, error) {
	sourceConnector, err := connectorRegistry.CreateSourceConnector(config.Type, config.Config)
	if err != nil {
		return nil, fmt.Errorf("failed to create source connector: %w", err)
	}

	sinkConnector, err := connectorRegistry.CreateSinkConnector(config.Type, config.Config)
	if err != nil {
		return nil, fmt.Errorf("failed to create sink connector: %w", err)
	}

	stage := NewBidirectionalConnectorStage(config.ID, config.Type, sourceConnector, sinkConnector)
	return stage, nil
}

// createTransformStage creates a transformation stage
//
// Params:
// - config: the stage configuration
//
// Return:
// - Stage: the created transform stage
// - error: any error that occurred during creation
func (f *DefaultStageFactory) createTransformStage(config *types.StageConfig) (Stage, error) {
	// Validate transformation configuration
	if err := transform.ValidateTransformationConfig(config.Config); err != nil {
		return nil, fmt.Errorf("invalid transformation configuration: %w", err)
	}

	// Create transform stage
	transformStage, err := transform.NewDefaultTransformStage(config.ID, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create transform stage: %w", err)
	}

	return transformStage, nil
}

// determineStageRole determines the role of a stage based on its inputs and outputs
//
// Params:
// - config: the stage configuration
//
// Return:
// - string: the determined stage role ("source", "sink", "both", or "unknown")
func (f *DefaultStageFactory) determineStageRole(config *types.StageConfig) string {
	hasInputs := len(config.Inputs) > 0
	hasOutputs := len(config.Outputs) > 0

	if !hasInputs && hasOutputs {
		return "source"
	}
	if hasInputs && !hasOutputs {
		return "sink"
	}
	if hasInputs && hasOutputs {
		return "both"
	}

	return "unknown"
}

// isSupportedType checks if the given stage type is supported
//
// Params:
// - stageType: the stage type to check
//
// Return:
// - bool: true if the stage type is supported, false otherwise
func (f *DefaultStageFactory) isSupportedType(stageType string) bool {
	supportedTypes := f.GetSupportedTypes()
	for _, supported := range supportedTypes {
		if supported == stageType {
			return true
		}
	}
	return false
}

// validateStageConnections validates the stage connections based on its role
//
// Params:
// - config: the stage configuration to validate
//
// Return:
// - error: any validation error
func (f *DefaultStageFactory) validateStageConnections(config *types.StageConfig) error {
	stageRole := f.determineStageRole(config)

	switch stageRole {
	case "source":
		if len(config.Outputs) == 0 {
			return fmt.Errorf("source stage must have at least one output")
		}
	case "sink":
		if len(config.Inputs) == 0 {
			return fmt.Errorf("sink stage must have at least one input")
		}
	case "both":
		if len(config.Inputs) == 0 {
			return fmt.Errorf("bidirectional stage must have at least one input")
		}
		if len(config.Outputs) == 0 {
			return fmt.Errorf("bidirectional stage must have at least one output")
		}
	default:
		return fmt.Errorf("stage must have inputs or outputs defined")
	}

	return nil
}

// ConnectorSourceStage represents a source stage that reads from a connector
type ConnectorSourceStage struct {
	*BaseStage
	connector connectors.SourceConnector
}

// NewConnectorSourceStage creates a new connector source stage
//
// Params:
// - id: the unique identifier for the stage
// - stageType: the type of stage
// - connector: the source connector
//
// Return:
// - *ConnectorSourceStage: the created source stage
func NewConnectorSourceStage(id, stageType string, connector connectors.SourceConnector) *ConnectorSourceStage {
	return &ConnectorSourceStage{
		BaseStage: NewBaseStage(id, stageType),
		connector: connector,
	}
}

// Read reads data from the connector based on the provided partition
//
// Params:
// - ctx: the context for the operation
// - partition: the partition to read from
//
// Return:
// - *types.Batch: the batch of records read
// - error: any error that occurred during reading
func (s *ConnectorSourceStage) Read(ctx context.Context, partition *types.Partition) (*types.Batch, error) {
	if !s.IsRunning() {
		return nil, fmt.Errorf(constants.ErrorStageNotRunning)
	}

	// Get batch size from config or use default
	batchSize := constants.DefaultBatchSize
	if s.config.Batch.Size > 0 {
		batchSize = s.config.Batch.Size
	}

	batch, err := s.connector.ReadBatch(ctx, partition, batchSize)
	if err != nil {
		return nil, s.HandleError(ctx, err, nil)
	}

	s.UpdateProgress(int64(batch.Size))
	return batch, nil
}

// GetPartitions retrieves the partitions for this source stage
//
// Params:
// - ctx: the context for the operation
//
// Return:
// - []*types.Partition: list of partitions
// - error: any error that occurred during partition retrieval
func (s *ConnectorSourceStage) GetPartitions(ctx context.Context) ([]*types.Partition, error) {
	// Get optimal partition size from connector
	optimalSize, err := s.connector.GetOptimalPartitionSize(ctx)
	if err != nil {
		// Fallback to default size
		optimalSize = constants.DefaultPartitionSize
	}

	// Override with config if specified
	if s.config.Partitioning != nil && s.config.Partitioning.PartitionSize > 0 {
		optimalSize = s.config.Partitioning.PartitionSize
	}

	spec := &types.PartitionSpec{
		Type: types.PartitionTypePrimaryKey,
		Size: optimalSize,
	}

	// Use partitioning strategy from config if specified
	if s.config.Partitioning != nil && s.config.Partitioning.Strategy != "" {
		spec.Type = types.PartitionType(s.config.Partitioning.Strategy)
	}

	return s.connector.GeneratePartitions(ctx, spec)
}

// EstimateWork estimates the work required for this stage
//
// Params:
// - ctx: the context for the operation
//
// Return:
// - *WorkEstimate: the work estimate
// - error: any error that occurred during estimation
func (s *ConnectorSourceStage) EstimateWork(ctx context.Context) (*WorkEstimate, error) {
	rowCount, err := s.connector.EstimateRowCount(ctx)
	if err != nil {
		return nil, err
	}

	partitions, err := s.GetPartitions(ctx)
	if err != nil {
		return nil, err
	}

	// Calculate estimated size (assuming average 1KB per record)
	estimatedSizeMB := rowCount / constants.DefaultRecordsPerMB

	// Calculate estimated time based on throughput
	throughputRPS := int64(constants.DefaultThroughputRPS)
	if s.config.Batch.Size > 0 {
		// Adjust throughput based on batch size
		throughputRPS = int64(s.config.Batch.Size * constants.DefaultBatchesPerSecond)
	}
	estimatedTimeS := rowCount / throughputRPS
	if estimatedTimeS == 0 {
		estimatedTimeS = constants.DefaultMinimumTimeSeconds
	}

	return &WorkEstimate{
		TotalPartitions: int64(len(partitions)),
		TotalRecords:    rowCount,
		EstimatedSizeMB: estimatedSizeMB,
		EstimatedTimeS:  estimatedTimeS,
	}, nil
}

// ConnectorSinkStage represents a sink stage that writes to a connector
type ConnectorSinkStage struct {
	*BaseStage
	connector connectors.SinkConnector
}

// NewConnectorSinkStage creates a new connector sink stage
//
// Params:
// - id: the unique identifier for the stage
// - stageType: the type of stage
// - connector: the sink connector
//
// Return:
// - *ConnectorSinkStage: the created sink stage
func NewConnectorSinkStage(id, stageType string, connector connectors.SinkConnector) *ConnectorSinkStage {
	return &ConnectorSinkStage{
		BaseStage: NewBaseStage(id, stageType),
		connector: connector,
	}
}

// Write writes a batch of data to the connector
//
// Params:
// - ctx: the context for the operation
// - batch: the batch of records to write
//
// Return:
// - error: any error that occurred during writing
func (s *ConnectorSinkStage) Write(ctx context.Context, batch *types.Batch) error {
	if !s.IsRunning() {
		return fmt.Errorf(constants.ErrorStageNotRunning)
	}

	if err := s.connector.WriteBatch(ctx, batch); err != nil {
		return s.HandleError(ctx, err, batch)
	}

	s.UpdateProgress(int64(batch.Size))
	return nil
}

// Flush flushes any buffered data to the connector
//
// Params:
// - ctx: the context for the operation
//
// Return:
// - error: any error that occurred during flushing
func (s *ConnectorSinkStage) Flush(ctx context.Context) error {
	// Check if connector supports flushing
	if flusher, ok := s.connector.(interface{ Flush(context.Context) error }); ok {
		return flusher.Flush(ctx)
	}
	return nil // Connector doesn't support flushing
}

// PrepareTarget prepares the target schema for the connector
//
// Params:
// - ctx: the context for the operation
// - schema: the schema to prepare
//
// Return:
// - error: any error that occurred during preparation
func (s *ConnectorSinkStage) PrepareTarget(ctx context.Context, schema *types.Schema) error {
	return s.connector.PrepareTarget(ctx, schema)
}

type BidirectionalConnectorStage struct {
	*BaseStage
	sourceConnector connectors.SourceConnector
	sinkConnector   connectors.SinkConnector
}

func NewBidirectionalConnectorStage(id, stageType string, sourceConnector connectors.SourceConnector, sinkConnector connectors.SinkConnector) *BidirectionalConnectorStage {
	return &BidirectionalConnectorStage{
		BaseStage:       NewBaseStage(id, stageType),
		sourceConnector: sourceConnector,
		sinkConnector:   sinkConnector,
	}
}

func (s *ConnectorSourceStage) GetConfig() *types.StageConfig {
	return s.BaseStage.GetConfig()
}

func (s *ConnectorSourceStage) IsRunning() bool {
	return s.BaseStage.IsRunning()
}

func (s *ConnectorSinkStage) GetConfig() *types.StageConfig {
	return s.BaseStage.GetConfig()
}

func (s *ConnectorSinkStage) IsRunning() bool {
	return s.BaseStage.IsRunning()
}

func (s *BidirectionalConnectorStage) GetConfig() *types.StageConfig {
	return s.BaseStage.GetConfig()
}

func (s *BidirectionalConnectorStage) IsRunning() bool {
	return s.BaseStage.IsRunning()
}
