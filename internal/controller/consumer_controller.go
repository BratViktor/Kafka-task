package controller

import (
	"context"
	"sync/atomic"

	"go.uber.org/zap"

	"Kafka-task/internal/domain"
	"Kafka-task/internal/usecase"
)

type ConsumerController struct {
	consumer usecase.MessageConsumer
	logger   *zap.Logger
	counter  atomic.Int64
}

func NewConsumerController(consumer usecase.MessageConsumer, logger *zap.Logger) *ConsumerController {
	return &ConsumerController{
		consumer: consumer,
		logger:   logger,
	}
}

func (c *ConsumerController) Run(ctx context.Context) error {
	c.logger.Info("starting consumer")

	handler := func(msg domain.Message) error {
		count := c.counter.Add(1)
		c.logger.Info("message received",
			zap.String("message_id", msg.ID),
			zap.String("payload", msg.Payload),
			zap.Time("created_at", msg.CreatedAt),
			zap.Int64("total_consumed", count),
		)
		return nil
	}

	if err := c.consumer.Consume(ctx, handler); err != nil {
		return err
	}

	<-ctx.Done()
	c.logger.Info("consumer shutting down", zap.Int64("total_consumed", c.counter.Load()))
	return nil
}

func (c *ConsumerController) Close() error {
	return c.consumer.Close()
}
