package usecase

import (
	"Kafka-task/internal/domain"
	"context"
)

type MessageProducer interface {
	Publish(ctx context.Context, msg domain.Message) error
	Close() error
}
