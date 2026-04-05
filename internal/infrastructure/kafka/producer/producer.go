package producer

import (
	"Kafka-task/internal/core"
	"encoding/json"
	"fmt"
	"math/rand"
	"strconv"
	"strings"

	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

// KafkaProducer обёртка над sarama.SyncProducer
type KafkaProducer struct {
	producer sarama.SyncProducer
	topic    string
	logger   *zap.Logger
	batchMin int
	batchMax int
}

// NewKafkaProducer создаёт синхронного продюсера
func NewKafkaProducer(brokers []string, topic string, logger *zap.Logger, batchMin, batchMax, retryMax int) (*KafkaProducer, error) {
	config := sarama.NewConfig()
	config.Version = sarama.MaxVersion
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = retryMax
	config.Producer.Return.Successes = true

	client, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return nil, fmt.Errorf("create sync producer: %w", err)
	}

	return &KafkaProducer{
		producer: client,
		topic:    topic,
		logger:   logger,
		batchMin: batchMin,
		batchMax: batchMax,
	}, nil
}

// SendEvent отправляет одно событие
func (k *KafkaProducer) SendEvent(event core.Event) error {
	bytes, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	msg := &sarama.ProducerMessage{
		Topic: k.topic,
		Value: sarama.ByteEncoder(bytes),
	}

	partition, offset, err := k.producer.SendMessage(msg)
	if err != nil {
		return fmt.Errorf("send message: %w", err)
	}

	k.logger.Info("message sent",
		zap.String("topic", k.topic),
		zap.Int32("partition", partition),
		zap.Int64("offset", offset),
		zap.String("event_type", event.TypeID),
	)
	return nil
}

// SendRandomBatch отправляет случайное количество сообщений (от batchMin до batchMax)
func (k *KafkaProducer) SendRandomBatch() error {
	n := rand.Intn(k.batchMax-k.batchMin+1) + k.batchMin
	k.logger.Info("starting batch", zap.Int("batch_size", n))

	for i := 0; i < n; i++ {
		// Используем strings.Builder для формирования сообщения
		var sb strings.Builder
		sb.WriteString("message ")
		sb.WriteString(strconv.Itoa(i + 1))
		sb.WriteString(" of ")
		sb.WriteString(strconv.Itoa(n))

		event := core.Event{
			TypeID:  "random",
			Message: sb.String(),
		}

		if err := k.SendEvent(event); err != nil {
			return fmt.Errorf("send event %d/%d: %w", i+1, n, err)
		}
	}
	k.logger.Info("batch completed", zap.Int("sent", n))
	return nil
}

// Close закрывает продюсера
func (k *KafkaProducer) Close() error {
	return k.producer.Close()
}
