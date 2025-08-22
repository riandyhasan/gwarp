package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	ErrorConfigRequired = "kafka config is required"
)

type KafkaConnector struct {
	config *KafkaConfig
	client *KafkaClient
}

func NewKafkaConnector(config map[string]interface{}) (*KafkaConnector, error) {
	if config == nil {
		return nil, fmt.Errorf(ErrorConfigRequired)
	}

	kafkaConfig := &KafkaConfig{
		Brokers:          []string{constants.DefaultKafkaBroker}, // Default broker
		Topic:            "",
		ConsumerGroup:    constants.DefaultKafkaConsumerGroup,
		PartitionKey:     "",
		SecurityProtocol: constants.DefaultKafkaSecurityProtocol,
		BatchSize:        constants.DefaultBatchSize,
		TimeoutMS:        constants.DefaultKafkaTimeoutMS, // Default timeout
	}

	// Parse config map with proper defaults and validation
	if err := parseKafkaConfig(config, kafkaConfig); err != nil {
		return nil, fmt.Errorf("failed to parse kafka config: %w", err)
	}

	// Validate required fields
	if len(kafkaConfig.Brokers) == 0 {
		return nil, fmt.Errorf("brokers are required")
	}
	if kafkaConfig.Topic == "" {
		return nil, fmt.Errorf("topic is required")
	}

	client, err := NewKafkaClient(kafkaConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka client: %w", err)
	}

	return &KafkaConnector{
		config: kafkaConfig,
		client: client,
	}, nil
}

// parseKafkaConfig parses the configuration map and sets values on the KafkaConfig
//
// Params:
// - config: the configuration map
// - kafkaConfig: the KafkaConfig to populate
//
// Return:
// - error: any error that occurred during parsing
func parseKafkaConfig(config map[string]interface{}, kafkaConfig *KafkaConfig) error {
	// Parse brokers
	if brokers, exists := config[constants.ConfigKeyBrokers]; exists {
		if err := parseBrokers(brokers, kafkaConfig); err != nil {
			return fmt.Errorf("invalid brokers configuration: %w", err)
		}
	}

	// Parse topic
	if topic, exists := config[constants.ConfigKeyTopic]; exists {
		if topicStr, ok := topic.(string); ok {
			kafkaConfig.Topic = topicStr
		} else {
			return fmt.Errorf("topic must be a string")
		}
	}

	// Parse consumer group
	if consumerGroup, exists := config[constants.ConfigKeyConsumerGroup]; exists {
		if groupStr, ok := consumerGroup.(string); ok {
			kafkaConfig.ConsumerGroup = groupStr
		} else {
			return fmt.Errorf("consumer_group must be a string")
		}
	}

	// Parse partition key
	if partitionKey, exists := config[constants.ConfigKeyPartitionKey]; exists {
		if keyStr, ok := partitionKey.(string); ok {
			kafkaConfig.PartitionKey = keyStr
		} else {
			return fmt.Errorf("partition_key must be a string")
		}
	}

	// Parse security protocol
	if securityProtocol, exists := config[constants.ConfigKeySecurityProtocol]; exists {
		if protocolStr, ok := securityProtocol.(string); ok {
			kafkaConfig.SecurityProtocol = protocolStr
		} else {
			return fmt.Errorf("security_protocol must be a string")
		}
	}

	// Parse batch size
	if batchSize, exists := config[constants.ConfigKeyBatchSize]; exists {
		if err := parseBatchSize(batchSize, kafkaConfig); err != nil {
			return fmt.Errorf("invalid batch_size: %w", err)
		}
	}

	// Parse timeout
	if timeoutMS, exists := config[constants.ConfigKeyTimeoutMS]; exists {
		if err := parseTimeoutMS(timeoutMS, kafkaConfig); err != nil {
			return fmt.Errorf("invalid timeout_ms: %w", err)
		}
	}

	// Parse additional Kafka-specific configurations
	if err := parseAdvancedKafkaConfig(config, kafkaConfig); err != nil {
		return fmt.Errorf("invalid advanced configuration: %w", err)
	}

	return nil
}

// parseBrokers parses the brokers configuration
//
// Params:
// - brokers: the brokers value from config
// - kafkaConfig: the KafkaConfig to update
//
// Return:
// - error: any error that occurred during parsing
func parseBrokers(brokers interface{}, kafkaConfig *KafkaConfig) error {
	switch v := brokers.(type) {
	case []string:
		kafkaConfig.Brokers = v
	case []interface{}:
		brokerList := make([]string, len(v))
		for i, broker := range v {
			if brokerStr, ok := broker.(string); ok {
				brokerList[i] = brokerStr
			} else {
				return fmt.Errorf("broker at index %d must be a string", i)
			}
		}
		kafkaConfig.Brokers = brokerList
	case string:
		kafkaConfig.Brokers = []string{v}
	default:
		return fmt.Errorf("brokers must be a string, []string, or []interface{}")
	}
	return nil
}

// parseBatchSize parses the batch size configuration
//
// Params:
// - batchSize: the batch size value from config
// - kafkaConfig: the KafkaConfig to update
//
// Return:
// - error: any error that occurred during parsing
func parseBatchSize(batchSize interface{}, kafkaConfig *KafkaConfig) error {
	switch v := batchSize.(type) {
	case int:
		if v <= 0 {
			return fmt.Errorf("batch_size must be positive")
		}
		kafkaConfig.BatchSize = v
	case float64:
		if v <= 0 {
			return fmt.Errorf("batch_size must be positive")
		}
		kafkaConfig.BatchSize = int(v)
	default:
		return fmt.Errorf("batch_size must be a number")
	}
	return nil
}

// parseTimeoutMS parses the timeout configuration
//
// Params:
// - timeoutMS: the timeout value from config
// - kafkaConfig: the KafkaConfig to update
//
// Return:
// - error: any error that occurred during parsing
func parseTimeoutMS(timeoutMS interface{}, kafkaConfig *KafkaConfig) error {
	switch v := timeoutMS.(type) {
	case int:
		if v <= 0 {
			return fmt.Errorf("timeout_ms must be positive")
		}
		kafkaConfig.TimeoutMS = v
	case float64:
		if v <= 0 {
			return fmt.Errorf("timeout_ms must be positive")
		}
		kafkaConfig.TimeoutMS = int(v)
	default:
		return fmt.Errorf("timeout_ms must be a number")
	}
	return nil
}

// parseAdvancedKafkaConfig parses advanced Kafka configuration options
//
// Params:
// - config: the configuration map
// - kafkaConfig: the KafkaConfig to update
//
// Return:
// - error: any error that occurred during parsing
func parseAdvancedKafkaConfig(config map[string]interface{}, kafkaConfig *KafkaConfig) error {
	// Parse SASL configuration
	if saslConfig, exists := config[constants.ConfigKeySASL]; exists {
		if saslMap, ok := saslConfig.(map[string]interface{}); ok {
			if err := parseSASLConfig(saslMap, kafkaConfig); err != nil {
				return fmt.Errorf("invalid SASL configuration: %w", err)
			}
		} else {
			return fmt.Errorf("sasl must be a map")
		}
	}

	// Parse SSL configuration
	if sslConfig, exists := config[constants.ConfigKeySSL]; exists {
		if sslMap, ok := sslConfig.(map[string]interface{}); ok {
			if err := parseSSLConfig(sslMap, kafkaConfig); err != nil {
				return fmt.Errorf("invalid SSL configuration: %w", err)
			}
		} else {
			return fmt.Errorf("ssl must be a map")
		}
	}

	// Parse producer/consumer specific configurations
	if producerConfig, exists := config[constants.ConfigKeyProducer]; exists {
		if producerMap, ok := producerConfig.(map[string]interface{}); ok {
			if err := parseProducerConfig(producerMap, kafkaConfig); err != nil {
				return fmt.Errorf("invalid producer configuration: %w", err)
			}
		} else {
			return fmt.Errorf("producer must be a map")
		}
	}

	if consumerConfig, exists := config[constants.ConfigKeyConsumer]; exists {
		if consumerMap, ok := consumerConfig.(map[string]interface{}); ok {
			if err := parseConsumerConfig(consumerMap, kafkaConfig); err != nil {
				return fmt.Errorf("invalid consumer configuration: %w", err)
			}
		} else {
			return fmt.Errorf("consumer must be a map")
		}
	}

	return nil
}

// parseSASLConfig parses SASL authentication configuration
//
// Params:
// - saslMap: the SASL configuration map
// - kafkaConfig: the KafkaConfig to update
//
// Return:
// - error: any error that occurred during parsing
func parseSASLConfig(saslMap map[string]interface{}, kafkaConfig *KafkaConfig) error {
	// This would parse SASL username, password, mechanism, etc.
	// For now, we'll just validate the structure
	if mechanism, exists := saslMap[constants.ConfigKeySASLMechanism]; exists {
		if mechanismStr, ok := mechanism.(string); ok {
			// Store SASL mechanism in metadata for the client to use
			if kafkaConfig.Metadata == nil {
				kafkaConfig.Metadata = make(map[string]interface{})
			}
			kafkaConfig.Metadata[constants.MetadataKeySASLMechanism] = mechanismStr
		} else {
			return fmt.Errorf("sasl.mechanism must be a string")
		}
	}

	if username, exists := saslMap[constants.ConfigKeySASLUsername]; exists {
		if usernameStr, ok := username.(string); ok {
			if kafkaConfig.Metadata == nil {
				kafkaConfig.Metadata = make(map[string]interface{})
			}
			kafkaConfig.Metadata[constants.MetadataKeySASLUsername] = usernameStr
		} else {
			return fmt.Errorf("sasl.username must be a string")
		}
	}

	if password, exists := saslMap[constants.ConfigKeySASLPassword]; exists {
		if passwordStr, ok := password.(string); ok {
			if kafkaConfig.Metadata == nil {
				kafkaConfig.Metadata = make(map[string]interface{})
			}
			kafkaConfig.Metadata[constants.MetadataKeySASLPassword] = passwordStr
		} else {
			return fmt.Errorf("sasl.password must be a string")
		}
	}

	return nil
}

// parseSSLConfig parses SSL configuration
//
// Params:
// - sslMap: the SSL configuration map
// - kafkaConfig: the KafkaConfig to update
//
// Return:
// - error: any error that occurred during parsing
func parseSSLConfig(sslMap map[string]interface{}, kafkaConfig *KafkaConfig) error {
	// This would parse SSL certificate paths, etc.
	// For now, we'll just validate the structure
	if enabled, exists := sslMap[constants.ConfigKeySSLEnabled]; exists {
		if enabledBool, ok := enabled.(bool); ok {
			if kafkaConfig.Metadata == nil {
				kafkaConfig.Metadata = make(map[string]interface{})
			}
			kafkaConfig.Metadata[constants.MetadataKeySSLEnabled] = enabledBool
		} else {
			return fmt.Errorf("ssl.enabled must be a boolean")
		}
	}

	return nil
}

// parseProducerConfig parses producer-specific configuration
//
// Params:
// - producerMap: the producer configuration map
// - kafkaConfig: the KafkaConfig to update
//
// Return:
// - error: any error that occurred during parsing
func parseProducerConfig(producerMap map[string]interface{}, kafkaConfig *KafkaConfig) error {
	// Parse producer-specific settings like acks, compression, etc.
	if acks, exists := producerMap[constants.ConfigKeyProducerAcks]; exists {
		if acksStr, ok := acks.(string); ok {
			if kafkaConfig.Metadata == nil {
				kafkaConfig.Metadata = make(map[string]interface{})
			}
			kafkaConfig.Metadata[constants.MetadataKeyProducerAcks] = acksStr
		} else {
			return fmt.Errorf("producer.acks must be a string")
		}
	}

	if compression, exists := producerMap[constants.ConfigKeyProducerCompression]; exists {
		if compressionStr, ok := compression.(string); ok {
			if kafkaConfig.Metadata == nil {
				kafkaConfig.Metadata = make(map[string]interface{})
			}
			kafkaConfig.Metadata[constants.MetadataKeyProducerCompression] = compressionStr
		} else {
			return fmt.Errorf("producer.compression must be a string")
		}
	}

	return nil
}

// parseConsumerConfig parses consumer-specific configuration
//
// Params:
// - consumerMap: the consumer configuration map
// - kafkaConfig: the KafkaConfig to update
//
// Return:
// - error: any error that occurred during parsing
func parseConsumerConfig(consumerMap map[string]interface{}, kafkaConfig *KafkaConfig) error {
	// Parse consumer-specific settings like auto.offset.reset, etc.
	if autoOffsetReset, exists := consumerMap[constants.ConfigKeyConsumerAutoOffsetReset]; exists {
		if autoOffsetResetStr, ok := autoOffsetReset.(string); ok {
			if kafkaConfig.Metadata == nil {
				kafkaConfig.Metadata = make(map[string]interface{})
			}
			kafkaConfig.Metadata[constants.MetadataKeyConsumerAutoOffsetReset] = autoOffsetResetStr
		} else {
			return fmt.Errorf("consumer.auto_offset_reset must be a string")
		}
	}

	if enableAutoCommit, exists := consumerMap[constants.ConfigKeyConsumerEnableAutoCommit]; exists {
		if enableAutoCommitBool, ok := enableAutoCommit.(bool); ok {
			if kafkaConfig.Metadata == nil {
				kafkaConfig.Metadata = make(map[string]interface{})
			}
			kafkaConfig.Metadata[constants.MetadataKeyConsumerEnableAutoCommit] = enableAutoCommitBool
		} else {
			return fmt.Errorf("consumer.enable_auto_commit must be a boolean")
		}
	}

	return nil
}

// Connector interface implementation
func (c *KafkaConnector) Connect(ctx context.Context) error {
	return c.client.TestConnection(ctx)
}

func (c *KafkaConnector) Disconnect() error {
	return c.client.Close()
}

func (c *KafkaConnector) ValidateConfig() error {
	if len(c.config.Brokers) == 0 {
		return fmt.Errorf("brokers are required")
	}
	if c.config.Topic == "" {
		return fmt.Errorf("topic is required")
	}
	return nil
}

func (c *KafkaConnector) TestConnectivity(ctx context.Context) error {
	return c.client.TestConnection(ctx)
}

func (c *KafkaConnector) GetConnectorType() string {
	return "kafka"
}

func (c *KafkaConnector) IsConnected() bool {
	return c.client != nil
}

func (c *KafkaConnector) DetectSchema(ctx context.Context) (*types.Schema, error) {
	// For Kafka, we'll create a generic schema since messages can be in various formats
	return &types.Schema{
		TableName: c.config.Topic,
		Columns: []*types.Column{
			{
				Name:         "key",
				DataType:     "string",
				StandardType: types.DataTypeString,
				Nullable:     true,
				Position:     0,
			},
			{
				Name:         "value",
				DataType:     "string",
				StandardType: types.DataTypeString,
				Nullable:     true,
				Position:     1,
			},
			{
				Name:         "partition",
				DataType:     "integer",
				StandardType: types.DataTypeInt32,
				Nullable:     false,
				Position:     2,
			},
			{
				Name:         "offset",
				DataType:     "integer",
				StandardType: types.DataTypeInt64,
				Nullable:     false,
				Position:     3,
			},
			{
				Name:         "timestamp",
				DataType:     "timestamp",
				StandardType: types.DataTypeTimestamp,
				Nullable:     false,
				Position:     4,
			},
		},
		CreatedAt: time.Now(),
	}, nil
}

func (c *KafkaConnector) GeneratePartitions(ctx context.Context, spec *types.PartitionSpec) ([]*types.Partition, error) {
	// For Kafka, we'll partition by topic partitions
	partitions, err := c.client.GetPartitions()
	if err != nil {
		return nil, err
	}

	var kafkaPartitions []*types.Partition
	for _, partitionID := range partitions {
		partition := &types.Partition{
			ID:            fmt.Sprintf("kafka_partition_%d", partitionID),
			Name:          fmt.Sprintf("Kafka Partition %d", partitionID),
			Type:          types.PartitionTypeList,
			StartValue:    partitionID,
			EndValue:      partitionID,
			EstimatedRows: constants.DefaultPartitionSize, // Rough estimate
			Status:        types.PartitionStatusPending,
			Properties: map[string]interface{}{
				"partition_id": partitionID,
				"topic":        c.config.Topic,
				"brokers":      c.config.Brokers,
			},
			CreatedAt: time.Now(),
		}

		kafkaPartitions = append(kafkaPartitions, partition)
	}

	return kafkaPartitions, nil
}

func (c *KafkaConnector) GetOptimalPartitionSize(ctx context.Context) (int64, error) {
	// For Kafka, optimal batch size depends on message size and throughput
	return int64(c.config.BatchSize), nil
}

// SourceConnector implementation
func (c *KafkaConnector) ReadBatch(ctx context.Context, partition *types.Partition, batchSize int) (*types.Batch, error) {
	if batchSize <= 0 {
		batchSize = c.config.BatchSize
	}

	// For Kafka source, we'll simulate reading messages
	// In a real implementation, this would use a Kafka consumer
	records := []map[string]interface{}{
		{
			"key":       "message_key_1",
			"value":     "message_value_1",
			"partition": 0,
			"offset":    int64(constants.DefaultBatchSize),
			"timestamp": time.Now(),
		},
		{
			"key":       "message_key_2",
			"value":     "message_value_2",
			"partition": 0,
			"offset":    int64(constants.DefaultBatchSize + 1),
			"timestamp": time.Now(),
		},
	}

	batch := &types.Batch{
		ID:        fmt.Sprintf("kafka_batch_%d", time.Now().UnixNano()),
		StageID:   "kafka-source",
		Size:      len(records),
		Records:   records,
		CreatedAt: time.Now(),
	}

	if partition != nil {
		batch.PartitionID = partition.ID
	}

	return batch, nil
}

func (c *KafkaConnector) GetReadSchema(ctx context.Context) (*types.Schema, error) {
	return c.DetectSchema(ctx)
}

func (c *KafkaConnector) EstimateRowCount(ctx context.Context) (int64, error) {
	// For Kafka, we can't easily estimate row count without consuming messages
	// This is a rough estimate based on topic size and partition count
	if c.client != nil {
		// Try to get actual partition count from Kafka
		partitions, err := c.client.GetPartitions()
		if err == nil && len(partitions) > 0 {
			// Estimate based on partition count and average messages per partition
			return int64(len(partitions) * constants.DefaultPartitionSize), nil // Assume default partition size messages per partition
		}
	}

	// Fallback estimate based on topic name or configuration
	return constants.MaxPartitionSize, nil
}

// Offset management methods
func (c *KafkaConnector) SetOffset(offsetKey string, offsetValue interface{}) error {
	// Store offset in Kafka consumer group or use the client's offset management
	return c.client.SetOffset(offsetKey, offsetValue)
}

func (c *KafkaConnector) GetOffset(offsetKey string) (interface{}, error) {
	// Retrieve offset from Kafka consumer group or use the client's offset management
	return c.client.GetOffset(offsetKey)
}

func (c *KafkaConnector) ResetOffset(offsetKey string) error {
	// Reset offset in Kafka consumer group or use the client's offset management
	return c.client.ResetOffset(offsetKey)
}

// SinkConnector implementation
func (c *KafkaConnector) WriteBatch(ctx context.Context, batch *types.Batch) error {
	if batch == nil || len(batch.Records) == 0 {
		return nil
	}

	// Convert batch records to Kafka messages
	var messages []map[string]interface{}
	for _, record := range batch.Records {
		key := ""
		if k, exists := record[constants.MessageKeyKey]; exists {
			if keyStr, ok := k.(string); ok {
				key = keyStr
			}
		}

		value := ""
		if v, exists := record[constants.MessageKeyValue]; exists {
			if valueStr, ok := v.(string); ok {
				value = valueStr
			} else {
				value = fmt.Sprintf("%v", v)
			}
		}

		messages = append(messages, map[string]interface{}{
			"key":   key,
			"value": value,
		})
	}

	return c.client.SendMessages(ctx, messages)
}

func (c *KafkaConnector) PrepareTarget(ctx context.Context, schema *types.Schema) error {
	// For Kafka, prepare target means ensuring the topic exists
	// This would typically involve creating the topic if it doesn't exist
	// For now, we'll just test connectivity
	return c.client.TestConnection(ctx)
}

func (c *KafkaConnector) GetWriteSchema(ctx context.Context) (*types.Schema, error) {
	return c.DetectSchema(ctx)
}

// Ensure KafkaConnector implements the required interfaces
var _ connectors.SourceConnector = (*KafkaConnector)(nil)
var _ connectors.SinkConnector = (*KafkaConnector)(nil)
