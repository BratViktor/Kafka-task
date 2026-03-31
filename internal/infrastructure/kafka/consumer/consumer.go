package consumer

import (
	"Kafka-task/internal/core"
	"encoding/json"
	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

type ConsumerGroupHandler struct {
	logger *zap.Logger
}

func NewConsumerGroupHandler(logger *zap.Logger) *ConsumerGroupHandler {
	return &ConsumerGroupHandler{
		logger: logger,
	}
}

func (h *ConsumerGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	h.logger.Info("setup consumer session", zap.Any("session", session))
	return nil
}
func (h *ConsumerGroupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	h.logger.Info("cleanup consumer session", zap.Any("session", session))
	return nil
}
func (h *ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			var event core.Event
			if err := json.Unmarshal(msg.Value, &event); err != nil {
				h.logger.Error("failed to unmarshal event",
					zap.ByteString("raw", msg.Value),
					zap.Error(err),
				)
				session.MarkMessage(msg, "")
				continue
			}
			h.logger.Info("event received",
				zap.String("type_id", event.TypeID),
				zap.String("message", event.Message),
				zap.Int64("offset", msg.Offset),
				zap.Int32("partition", msg.Partition),
			)
			session.MarkMessage(msg, "")
		case <-session.Context().Done():
			return nil
		}
	}
}
