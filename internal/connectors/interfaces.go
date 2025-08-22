package connectors

import (
	"context"

	"github.com/riandyhasan/gwarp/pkg/types"
)

//go:generate mockery --name=Connector --output=./mocks
type Connector interface {
	Connect(ctx context.Context) error
	Disconnect() error
	ValidateConfig() error
	TestConnectivity(ctx context.Context) error

	GetConnectorType() string
	IsConnected() bool

	DetectSchema(ctx context.Context) (*types.Schema, error)
	GeneratePartitions(ctx context.Context, spec *types.PartitionSpec) ([]*types.Partition, error)
	GetOptimalPartitionSize(ctx context.Context) (int64, error)
}

//go:generate mockery --name=SourceConnector --output=./mocks
type SourceConnector interface {
	Connector
	ReadBatch(ctx context.Context, partition *types.Partition, batchSize int) (*types.Batch, error)
	GetReadSchema(ctx context.Context) (*types.Schema, error)
	EstimateRowCount(ctx context.Context) (int64, error)

	// Offset management for checkpoint restoration
	SetOffset(offsetKey string, offsetValue interface{}) error
	GetOffset(offsetKey string) (interface{}, error)
	ResetOffset(offsetKey string) error
}

//go:generate mockery --name=SinkConnector --output=./mocks
type SinkConnector interface {
	Connector
	WriteBatch(ctx context.Context, batch *types.Batch) error
	PrepareTarget(ctx context.Context, schema *types.Schema) error
	GetWriteSchema(ctx context.Context) (*types.Schema, error)
}

//go:generate mockery --name=ConnectorFactory --output=./mocks
type ConnectorFactory interface {
	CreateConnector(configMap map[string]interface{}) (Connector, error)
	CreateSourceConnector(configMap map[string]interface{}) (SourceConnector, error)
	CreateSinkConnector(configMap map[string]interface{}) (SinkConnector, error)
	GetSupportedType() string
	ValidateConfig(configMap map[string]interface{}) error
	GetConfigSchema() map[string]interface{}
}

//go:generate mockery --name=Registry --output=./mocks
type Registry interface {
	RegisterFactory(connectorType string, factory ConnectorFactory) error
	GetFactory(connectorType string) (ConnectorFactory, bool)
	GetSupportedTypes() []string
	CreateConnector(connectorType string, configMap map[string]interface{}) (Connector, error)
	CreateSourceConnector(connectorType string, configMap map[string]interface{}) (SourceConnector, error)
	CreateSinkConnector(connectorType string, configMap map[string]interface{}) (SinkConnector, error)
	ValidateConnectorConfig(connectorType string, configMap map[string]interface{}) error
}
