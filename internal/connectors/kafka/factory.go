package kafka

import (
	"fmt"

	"github.com/riandyhasan/gwarp/internal/connectors"
)

type KafkaFactory struct{}

func NewKafkaFactory() *KafkaFactory {
	return &KafkaFactory{}
}

func (f *KafkaFactory) CreateConnector(configMap map[string]interface{}) (connectors.Connector, error) {
	return NewKafkaConnector(configMap)
}

func (f *KafkaFactory) CreateSourceConnector(configMap map[string]interface{}) (connectors.SourceConnector, error) {
	return NewKafkaConnector(configMap)
}

func (f *KafkaFactory) CreateSinkConnector(configMap map[string]interface{}) (connectors.SinkConnector, error) {
	return NewKafkaConnector(configMap)
}

func (f *KafkaFactory) GetSupportedType() string {
	return "kafka"
}

func (f *KafkaFactory) ValidateConfig(configMap map[string]interface{}) error {
	if configMap == nil {
		return fmt.Errorf("config is required")
	}

	requiredFields := []string{"brokers", "topic"}
	for _, field := range requiredFields {
		if value, exists := configMap[field]; !exists || value == "" {
			return fmt.Errorf("required field '%s' is missing or empty", field)
		}
	}

	return nil
}

func (f *KafkaFactory) GetConfigSchema() map[string]interface{} {
	return map[string]interface{}{
		"brokers": map[string]interface{}{
			"type":        "array",
			"description": "List of Kafka broker addresses",
			"required":    true,
			"items": map[string]interface{}{
				"type": "string",
			},
		},
		"topic": map[string]interface{}{
			"type":        "string",
			"description": "Kafka topic name",
			"required":    true,
		},
		"consumer_group": map[string]interface{}{
			"type":        "string",
			"description": "Consumer group ID",
			"required":    false,
			"default":     "gwarp-consumer",
		},
		"partition_key": map[string]interface{}{
			"type":        "string",
			"description": "Field to use as partition key",
			"required":    false,
		},
		"security_protocol": map[string]interface{}{
			"type":        "string",
			"description": "Security protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL)",
			"required":    false,
			"default":     "PLAINTEXT",
		},
		"batch_size": map[string]interface{}{
			"type":        "integer",
			"description": "Number of messages to process in each batch",
			"required":    false,
			"default":     1000,
		},
		"timeout_ms": map[string]interface{}{
			"type":        "integer",
			"description": "Request timeout in milliseconds",
			"required":    false,
			"default":     5000,
		},
	}
}
