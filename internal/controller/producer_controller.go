package controller

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"Kafka-task/internal/domain"
	"Kafka-task/internal/usecase"
)

type ProducerController struct {
	producer   usecase.MessageProducer
	batchSize  int
	maxDelayMs int // максимальная задержка в миллисекундах
	logger     *zap.Logger
}

func NewProducerController(producer usecase.MessageProducer, batchSize int, maxDelayMs int, logger *zap.Logger) *ProducerController {
	return &ProducerController{
		producer:   producer,
		batchSize:  batchSize,
		maxDelayMs: maxDelayMs,
		logger:     logger,
	}
}

func (c *ProducerController) Run(ctx context.Context) error {
	c.logger.Info("starting producer", zap.Int("batch_size", c.batchSize), zap.Int("max_delay_ms", c.maxDelayMs))
	for i := 0; i < c.batchSize; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		msg := domain.NewMessage(
			uuid.New().String(),
			fmt.Sprintf("message_%d_%d", time.Now().UnixNano(), i),
		)

		if err := c.producer.Publish(ctx, msg); err != nil {
			c.logger.Error("failed to publish message", zap.Error(err), zap.String("message_id", msg.ID))
			continue
		}

		if i%10 == 0 && i > 0 {
			c.logger.Info("progress", zap.Int("sent", i+1), zap.Int("total", c.batchSize))
		}

		if c.maxDelayMs > 0 {
			// случайная задержка от 0 до maxDelayMs миллисекунд
			delay := time.Duration(rand.Intn(c.maxDelayMs)) * time.Millisecond
			time.Sleep(delay)
		}
	}
	c.logger.Info("finished sending batch", zap.Int("total_sent", c.batchSize))
	return nil
}
