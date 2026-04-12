package producer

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

type ProducerApp struct{}

func (p *ProducerApp) Run() error {
	// 1. Конфиг
	cfg, err := config.Load("configs/config.yaml")
	if err != nil {
		return fmt.Errorf("config load failed: %w", err)
	}

	// 2. Логгер
	log, err := logger.New("info")
	if err != nil {
		return fmt.Errorf("logger init failed: %w", err)
	}
	defer log.Sync()

	// 3. Топик
	if err := kafka.EnsureTopic(cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.Version, log); err != nil {
		return fmt.Errorf("topic ensure failed: %w", err)
	}

	// 4. Продюсер
	producer, err := kafka.NewProducer(
		cfg.Kafka.Brokers,
		cfg.Kafka.Topic,
		log,
		cfg.Kafka.Producer.RequiredAcks,
		cfg.Kafka.Producer.Compression,
		cfg.Kafka.Producer.MaxRetries,
		cfg.Kafka.Version,
	)
	if err != nil {
		return fmt.Errorf("producer create failed: %w", err)
	}
	defer producer.Close()

	// 5. Контроллер
	prodCtrl := controller.NewProducerController(
		producer,
		cfg.Kafka.Producer.BatchSize,
		cfg.Kafka.Producer.DelayBetweenMessagesMs,
		log,
	)

	// 6. Graceful shutdown
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// 7. Запуск
	if err := prodCtrl.Run(ctx); err != nil && err != context.Canceled {
		return fmt.Errorf("producer run failed: %w", err)
	}

	log.Info("producer application finished successfully")
	return nil
}
