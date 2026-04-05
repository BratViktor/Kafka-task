package consumer

import (
	"Kafka-task/internal/core"
	"encoding/json"
	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

func (h *ConsumerGroupHandler) handleMessage(session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) {
	var event core.Event
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		h.logger.Error("unmarshal failed",
			zap.ByteString("raw", msg.Value),
			zap.Error(err),
		)
		session.MarkMessage(msg, "")
		return
	}
	h.logger.Info("event received",
		zap.String("type_id", event.TypeID),
		zap.String("message", event.Message),
		zap.Int64("offset", msg.Offset),
		zap.Int32("partition", msg.Partition),
	)
	session.MarkMessage(msg, "")
	h.logger.Info("message marked, waiting for auto-commit")
}
