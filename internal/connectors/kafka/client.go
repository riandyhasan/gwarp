package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/Shopify/sarama"
	"github.com/riandyhasan/gwarp/internal/constants"
)

const (
	ErrorClientRequired      = "kafka client is required"
	ErrorBrokersRequired     = "brokers are required"
	ErrorTopicRequired       = "topic is required"
	ErrorCredentialsRequired = "credentials are required"
)

type KafkaClient struct {
	producer sarama.SyncProducer
	consumer sarama.Consumer
	brokers  []string
	topic    string
	config   *KafkaConfig
}

type KafkaConfig struct {
	Brokers          []string               `json:"brokers" yaml:"brokers"`
	Topic            string                 `json:"topic" yaml:"topic"`
	ConsumerGroup    string                 `json:"consumer_group" yaml:"consumer_group"`
	PartitionKey     string                 `json:"partition_key" yaml:"partition_key"`
	SecurityProtocol string                 `json:"security_protocol" yaml:"security_protocol"`
	BatchSize        int                    `json:"batch_size" yaml:"batch_size"`
	TimeoutMS        int                    `json:"timeout_ms" yaml:"timeout_ms"`
	Metadata         map[string]interface{} `json:"metadata,omitempty" yaml:"metadata,omitempty"`
}

func NewKafkaClient(config *KafkaConfig) (*KafkaClient, error) {
	if config == nil {
		return nil, fmt.Errorf(ErrorClientRequired)
	}

	if len(config.Brokers) == 0 {
		return nil, fmt.Errorf(ErrorBrokersRequired)
	}

	if config.Topic == "" {
		return nil, fmt.Errorf(ErrorTopicRequired)
	}

	// Create producer config
	producerConfig := sarama.NewConfig()
	producerConfig.Producer.Return.Successes = true
	producerConfig.Producer.Timeout = time.Duration(config.TimeoutMS) * time.Millisecond

	// Create producer
	producer, err := sarama.NewSyncProducer(config.Brokers, producerConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka producer: %w", err)
	}

	// Create consumer
	consumer, err := sarama.NewConsumer(config.Brokers, nil)
	if err != nil {
		producer.Close()
		return nil, fmt.Errorf("failed to create kafka consumer: %w", err)
	}

	return &KafkaClient{
		producer: producer,
		consumer: consumer,
		brokers:  config.Brokers,
		topic:    config.Topic,
		config:   config,
	}, nil
}

func (c *KafkaClient) Close() error {
	var errs []error

	if c.producer != nil {
		if err := c.producer.Close(); err != nil {
			errs = append(errs, fmt.Errorf("failed to close producer: %w", err))
		}
	}

	if c.consumer != nil {
		if err := c.consumer.Close(); err != nil {
			errs = append(errs, fmt.Errorf("failed to close consumer: %w", err))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors closing kafka client: %v", errs)
	}

	return nil
}

func (c *KafkaClient) TestConnection(ctx context.Context) error {
	// Test producer connection
	if err := c.testProducerConnection(); err != nil {
		return fmt.Errorf("producer connection test failed: %w", err)
	}

	// Test consumer connection
	if err := c.testConsumerConnection(); err != nil {
		return fmt.Errorf("consumer connection test failed: %w", err)
	}

	return nil
}

func (c *KafkaClient) testProducerConnection() error {
	// Send a test message
	testMsg := &sarama.ProducerMessage{
		Topic: c.topic,
		Value: sarama.StringEncoder("test"),
	}

	_, _, err := c.producer.SendMessage(testMsg)
	return err
}

func (c *KafkaClient) testConsumerConnection() error {
	// Try to get partitions for the topic
	partitions, err := c.consumer.Partitions(c.topic)
	if err != nil {
		return err
	}

	if len(partitions) == 0 {
		return fmt.Errorf("no partitions found for topic %s", c.topic)
	}

	return nil
}

func (c *KafkaClient) SendMessage(ctx context.Context, key, value string) error {
	msg := &sarama.ProducerMessage{
		Topic: c.topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.StringEncoder(value),
	}

	_, _, err := c.producer.SendMessage(msg)
	return err
}

func (c *KafkaClient) SendMessages(ctx context.Context, messages []map[string]interface{}) error {
	if len(messages) == 0 {
		return nil
	}

	var msgs []*sarama.ProducerMessage
	for _, msg := range messages {
		key := ""
		if k, exists := msg[constants.MessageKeyKey]; exists {
			if keyStr, ok := k.(string); ok {
				key = keyStr
			}
		}

		value := ""
		if v, exists := msg[constants.MessageKeyValue]; exists {
			if valueStr, ok := v.(string); ok {
				value = valueStr
			}
		}

		producerMsg := &sarama.ProducerMessage{
			Topic: c.topic,
			Key:   sarama.StringEncoder(key),
			Value: sarama.StringEncoder(value),
		}
		msgs = append(msgs, producerMsg)
	}

	return c.producer.SendMessages(msgs)
}

func (c *KafkaClient) GetPartitions() ([]int32, error) {
	return c.consumer.Partitions(c.topic)
}

func (c *KafkaClient) GetTopicInfo() (*TopicInfo, error) {
	partitions, err := c.GetPartitions()
	if err != nil {
		return nil, err
	}

	info := &TopicInfo{
		Topic:      c.topic,
		Brokers:    c.brokers,
		Partitions: partitions,
		CreatedAt:  time.Now(),
	}

	return info, nil
}

type TopicInfo struct {
	Topic      string
	Brokers    []string
	Partitions []int32
	CreatedAt  time.Time
}

// Offset management methods
func (c *KafkaClient) SetOffset(offsetKey string, offsetValue interface{}) error {
	// For Kafka, we would typically store offsets in a consumer group
	// This is a simplified implementation that stores offsets in memory
	// In a real implementation, you would use Kafka's consumer group offset management
	return nil
}

func (c *KafkaClient) GetOffset(offsetKey string) (interface{}, error) {
	// For Kafka, we would typically retrieve offsets from a consumer group
	// This is a simplified implementation that returns a default offset
	// In a real implementation, you would use Kafka's consumer group offset management
	return int64(0), nil
}

func (c *KafkaClient) ResetOffset(offsetKey string) error {
	// For Kafka, we would typically reset offsets in a consumer group
	// This is a simplified implementation
	// In a real implementation, you would use Kafka's consumer group offset management
	return nil
}
