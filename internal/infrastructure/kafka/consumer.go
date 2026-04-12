package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"go.uber.org/zap"

	"Kafka-task/internal/domain"
)

type Consumer struct {
	client  sarama.ConsumerGroup
	topic   string
	groupID string
	logger  *zap.Logger
	handler func(msg domain.Message) error
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

type consumerGroupHandler struct {
	processFunc func(msg domain.Message) error
	logger      *zap.Logger
	ready       chan bool
}

func (h *consumerGroupHandler) Setup(sarama.ConsumerGroupSession) error {
	close(h.ready)
	return nil
}

func (h *consumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *consumerGroupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		var message domain.Message
		if err := json.Unmarshal(msg.Value, &message); err != nil {
			h.logger.Error("failed to unmarshal message", zap.Error(err), zap.ByteString("raw", msg.Value))
			continue
		}

		if err := h.processFunc(message); err != nil {
			h.logger.Error("failed to process message", zap.Error(err), zap.String("message_id", message.ID))
			continue
		}

		sess.MarkMessage(msg, "")
		h.logger.Debug("message consumed and marked", zap.String("message_id", message.ID), zap.Int64("offset", msg.Offset))
	}
	return nil
}

func NewConsumer(brokers []string, topic, groupID string, logger *zap.Logger, sessionTimeoutSec int, initialOffset string, kafkaVersion string) (*Consumer, error) {
	config := sarama.NewConfig()

	version, err := sarama.ParseKafkaVersion(kafkaVersion)
	if err != nil {
		return nil, fmt.Errorf("invalid kafka version: %w", err)
	}
	config.Version = version

	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin

	switch initialOffset {
	case "oldest":
		config.Consumer.Offsets.Initial = sarama.OffsetOldest
	case "newest":
		config.Consumer.Offsets.Initial = sarama.OffsetNewest
	default:
		config.Consumer.Offsets.Initial = sarama.OffsetOldest
	}

	config.Consumer.Group.Session.Timeout = time.Duration(sessionTimeoutSec) * time.Second

	client, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer group: %w", err)
	}

	return &Consumer{
		client:  client,
		topic:   topic,
		groupID: groupID,
		logger:  logger,
	}, nil
}

func (c *Consumer) Consume(ctx context.Context, handler func(msg domain.Message) error) error {
	c.handler = handler
	ctx, cancel := context.WithCancel(ctx)
	c.cancel = cancel

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			ready := make(chan bool)
			h := &consumerGroupHandler{
				processFunc: handler,
				logger:      c.logger,
				ready:       ready,
			}

			if err := c.client.Consume(ctx, []string{c.topic}, h); err != nil {
				c.logger.Error("consume error", zap.Error(err))
				return
			}

			<-ready
		}
	}()
	return nil
}

func (c *Consumer) Close() error {
	if c.cancel != nil {
		c.cancel()
	}
	c.wg.Wait()
	return c.client.Close()
}
