package usecase

import (
	"Kafka-task/internal/domain"
	"context"
)

type MessageConsumer interface {
	Consume(ctx context.Context, handler func(msg domain.Message) error) error
	Close() error
}
