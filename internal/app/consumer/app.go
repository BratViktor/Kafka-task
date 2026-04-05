package consumer

import (
	"Kafka-task/internal/infrastructure/kafka/consumer"
	"Kafka-task/internal/infrastructure/logger"
	"context"
	"os"
	"strconv"
	"time"

	"github.com/IBM/sarama"
	"github.com/joho/godotenv"
	"go.uber.org/zap"
)

type App struct {
	logger  *zap.Logger
	group   sarama.ConsumerGroup
	topic   string
	handler *consumer.ConsumerGroupHandler
	cancel  context.CancelFunc
}

func NewApp() (*App, error) {
	// .env
	if err := godotenv.Load(); err != nil {
		// не фатально
	}

	brokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	topic := getEnv("KAFKA_TOPIC", "test-topic")
	groupID := getEnv("KAFKA_CONSUMER_GROUP", "test-group")
	logDir := getEnv("LOG_DIR", "logs")
	const (
		defaultLogMaxSizeMB         = 10
		defaultLogMaxAgeDays        = 30
		defaultAutoCommitIntervalMs = 1000
	)
	logMaxSize := getEnvInt("LOG_MAX_SIZE_MB", defaultLogMaxSizeMB)
	logMaxAge := getEnvInt("LOG_MAX_AGE_DAYS", defaultLogMaxAgeDays)
	autoCommitIntervalMs := getEnvInt("KAFKA_AUTO_COMMIT_INTERVAL_MS", defaultAutoCommitIntervalMs)

	// Логгер
	logg, err := logger.NewLogger("consumer", logDir, logMaxSize, logMaxAge)
	if err != nil {
		return nil, err
	}

	// Конфиг Kafka
	config := sarama.NewConfig()
	config.Version = sarama.V1_0_0_0
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Offsets.AutoCommit.Enable = true
	config.Consumer.Offsets.AutoCommit.Interval = time.Duration(autoCommitIntervalMs) * time.Millisecond

	// Consumer group
	group, err := sarama.NewConsumerGroup([]string{brokers}, groupID, config)
	if err != nil {
		logg.Error("failed to create consumer group", zap.Error(err))
		return nil, err
	}

	handler := consumer.NewConsumerGroupHandler(logg)

	return &App{
		logger:  logg,
		group:   group,
		topic:   topic,
		handler: handler,
	}, nil
}

// Run запускает цикл потребления (блокирует до cancel)
func (a *App) Run() error {
	ctx, cancel := context.WithCancel(context.Background())
	a.cancel = cancel

	for {
		err := a.group.Consume(ctx, []string{a.topic}, a.handler)
		if err != nil {
			a.logger.Error("consume error", zap.Error(err))
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

// Shutdown останавливает consumer
func (a *App) Shutdown() {
	a.logger.Info("shutting down consumer")
	if a.cancel != nil {
		a.cancel()
	}
	// Даём время на финальные коммиты
	time.Sleep(2 * time.Second)
}

// Close закрывает ресурсы
func (a *App) Close() error {
	if a.group != nil {
		return a.group.Close()
	}
	return nil
}

// LogInfo вспомогательный метод
func (a *App) LogInfo(msg string) {
	a.logger.Info(msg)
}

// LogError вспомогательный метод
func (a *App) LogError(msg string, err error) {
	a.logger.Error(msg, zap.Error(err))
}

// вспомогательные функции (можно вынести в общий пакет)
func getEnv(key, defaultValue string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	v := os.Getenv(key)
	if v == "" {
		return defaultValue
	}
	i, err := strconv.Atoi(v)
	if err != nil {
		return defaultValue
	}
	return i
}
