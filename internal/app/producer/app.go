package producer

import (
	"Kafka-task/internal/infrastructure/kafka/producer"
	"Kafka-task/internal/infrastructure/logger"
	"math/rand"
	"os"
	"strconv"
	"time"

	"github.com/joho/godotenv"
	"go.uber.org/zap"
)

type App struct {
	logger *zap.Logger
	prod   *producer.KafkaProducer
}

func NewApp() (*App, error) {
	// Загружаем .env
	if err := godotenv.Load(); err != nil {
		// не фатально
	}
	const (
		defaultLogMaxSizeMB  = 10
		defaultLogMaxAgeDays = 30
		defaultBatchMin      = 100
		defaultBatchMax      = 200
		defaultRetryMax      = 5
	)
	// Читаем настройки
	brokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	topic := getEnv("KAFKA_TOPIC", "test-topic")
	logDir := getEnv("LOG_DIR", "logs")

	logMaxSize := getEnvInt("LOG_MAX_SIZE_MB", defaultLogMaxSizeMB)
	logMaxAge := getEnvInt("LOG_MAX_AGE_DAYS", defaultLogMaxAgeDays)
	batchMin := getEnvInt("PRODUCER_BATCH_MIN", defaultBatchMin)
	batchMax := getEnvInt("PRODUCER_BATCH_MAX", defaultBatchMax)
	retryMax := getEnvInt("KAFKA_PRODUCER_RETRY_MAX", defaultRetryMax)

	// Инициализация логгера
	logg, err := logger.NewLogger("producer", logDir, logMaxSize, logMaxAge)
	if err != nil {
		return nil, err
	}

	// Инициализация генератора случайных чисел
	rand.Seed(time.Now().UnixNano())

	// Создание продюсера
	prod, err := producer.NewKafkaProducer([]string{brokers}, topic, logg, batchMin, batchMax, retryMax)
	if err != nil {
		logg.Error("failed to create producer", zap.Error(err))
		return nil, err
	}

	return &App{
		logger: logg,
		prod:   prod,
	}, nil
}

// Run отправляет батч сообщений
func (a *App) Run() error {
	defer a.logger.Sync()
	return a.prod.SendRandomBatch()
}

// Close закрывает продюсера
func (a *App) Close() error {
	return a.prod.Close()
}

// LogInfo вспомогательный метод
func (a *App) LogInfo(msg string) {
	a.logger.Info(msg)
}

// LogError вспомогательный метод
func (a *App) LogError(msg string, err error) {
	a.logger.Error(msg, zap.Error(err))
}

// Вспомогательные функции для чтения env
func getEnv(key, defaultValue string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	valStr := os.Getenv(key)
	if valStr == "" {
		return defaultValue
	}
	val, err := strconv.Atoi(valStr)
	if err != nil {
		return defaultValue
	}
	return val
}
