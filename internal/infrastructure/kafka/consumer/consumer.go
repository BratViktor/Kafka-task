package consumer

import (
	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

type ConsumerGroupHandler struct {
	logger *zap.Logger
}

func NewConsumerGroupHandler(logger *zap.Logger) *ConsumerGroupHandler {
	return &ConsumerGroupHandler{logger: logger}
}

func (h *ConsumerGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	h.logger.Info("setup", zap.String("memberID", session.MemberID()))
	return nil
}

func (h *ConsumerGroupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	h.logger.Info("cleanup", zap.String("memberID", session.MemberID()))
	return nil
}

func (h *ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			h.handleMessage(session, msg)
		case <-session.Context().Done():
			return nil
		}
	}
}
