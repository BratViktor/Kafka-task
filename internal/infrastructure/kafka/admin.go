package kafka

import (
	"fmt"

	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

func EnsureTopic(brokers []string, topic string, kafkaVersion string, logger *zap.Logger) error {
	version, err := sarama.ParseKafkaVersion(kafkaVersion)
	if err != nil {
		return fmt.Errorf("invalid kafka version: %w", err)
	}
	config := sarama.NewConfig()
	config.Version = version

	admin, err := sarama.NewClusterAdmin(brokers, config)
	if err != nil {
		return fmt.Errorf("failed to create cluster admin: %w", err)
	}
	defer admin.Close()

	topics, err := admin.ListTopics()
	if err != nil {
		return fmt.Errorf("failed to list topics: %w", err)
	}

	if _, exists := topics[topic]; exists {
		logger.Info("topic already exists", zap.String("topic", topic))
		return nil
	}

	topicDetail := &sarama.TopicDetail{
		NumPartitions:     1,
		ReplicationFactor: 1,
	}
	if err := admin.CreateTopic(topic, topicDetail, false); err != nil {
		return fmt.Errorf("failed to create topic: %w", err)
	}
	logger.Info("topic created", zap.String("topic", topic))
	return nil
}
