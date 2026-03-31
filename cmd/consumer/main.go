package main

import (
	"Kafka-task/internal/infrastructure/kafka/consumer"
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

func main() {
	// 🔹 logger
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	// 🔹 Kafka config
	config := sarama.NewConfig()
	config.Version = sarama.V1_0_0_0

	// важно для consumer group
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	// 🔹 broker
	brokers := []string{"localhost:9092"}

	// 🔹 group
	groupID := "test-group"

	// 🔹 создаём consumer group
	group, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		log.Fatalf("error creating consumer group: %v", err)
	}
	defer group.Close()

	// 🔹 handler
	handler := consumer.NewConsumerGroupHandler(logger)

	// 🔹 context + graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// ловим CTRL+C
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		for {
			err := group.Consume(ctx, []string{"test-topic"}, handler)
			if err != nil {
				logger.Error("error from consumer", zap.Error(err))
			}
		}
	}()

	// ждём сигнал завершения
	<-sig
	logger.Info("shutting down consumer")
	cancel()
}
