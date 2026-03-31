package main

import (
	"Kafka-task/internal/infrastructure/kafka/producer"
	"Kafka-task/internal/infrastructure/logger"
	"go.uber.org/zap"
	"math/rand"
	"time"
)

func main() {
	// Инициализируем генератор случайных чисел один раз при старте
	rand.Seed(time.Now().UnixNano())

	logger := logger.NewLogger("producer", 10, 30)
	defer logger.Sync()

	prod, err := producer.NewKafkaProducer([]string{"localhost:9092"}, "test-topic", logger)
	if err != nil {
		logger.Fatal("failed to create producer", zap.Error(err))
	}
	defer prod.Close()

	if err := prod.SendRandomBatсh(); err != nil {
		logger.Error("failed to send batch", zap.Error(err))
	}
}
