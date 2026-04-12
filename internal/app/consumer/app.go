package kafka

import (
	"context"
	"fmt"
	"os/signal"
	"syscall"

	"Kafka-task/internal/controller"
	"Kafka-task/internal/infrastructure/config"
	"Kafka-task/internal/infrastructure/kafka"
	"Kafka-task/internal/logger"
)

type ConsumerApp struct{}

func (c *ConsumerApp) Run() error {
	cfg, err := config.Load("configs/config.yaml")
	if err != nil {
		return fmt.Errorf("config load failed: %w", err)
	}

	log, err := logger.New("info")
	if err != nil {
		return fmt.Errorf("logger init failed: %w", err)
	}
	defer log.Sync()

	consumer, err := kafka.NewConsumer(
		cfg.Kafka.Brokers,
		cfg.Kafka.Topic,
		cfg.Kafka.Consumer.GroupID,
		log,
		cfg.Kafka.Consumer.SessionTimeoutSeconds,
		cfg.Kafka.Consumer.InitialOffset,
		cfg.Kafka.Version,
	)
	if err != nil {
		return fmt.Errorf("consumer create failed: %w", err)
	}
	defer consumer.Close()

	consCtrl := controller.NewConsumerController(consumer, log)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if err := consCtrl.Run(ctx); err != nil && err != context.Canceled {
		return fmt.Errorf("consumer run failed: %w", err)
	}

	log.Info("consumer application finished successfully")
	return nil
}
