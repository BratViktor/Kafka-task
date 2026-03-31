package producer

import (
	"Kafka-task/internal/core"
	"encoding/json"
	"fmt"
	"github.com/IBM/sarama"
	"go.uber.org/zap"
	"math/rand"
)

// определяем структуру которая будет хранить продюсера и топик в который будет отправляться сообщение
type KafkaProducer struct {
	producer sarama.SyncProducer
	topic    string
	logger   *zap.Logger
}

// NewKafkaProducer создаёт синхронного продюсера Kafka.
// brokers: список адресов брокеров (например, []string{"localhost:9092"})
// topic: имя топика, в который будут отправляться сообщения
func NewKafkaProducer(brokers []string, topic string, logger *zap.Logger) (*KafkaProducer, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V1_0_0_0                 //моя версия
	config.Producer.RequiredAcks = sarama.WaitForAll //ждем подтверждение от всех реплик
	config.Producer.Retry.Max = 5                    // количество повторений
	config.Producer.Return.Successes = true

	client, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer fail, %s", err.Error())
	}
	return &KafkaProducer{
		producer: client,
		topic:    topic,
		logger:   logger,
	}, nil
}

// метод структуры Кафкапродюсер отправляет событие евент в кафка
func (k *KafkaProducer) SendEvent(event core.Event) error {
	bytes, err := json.Marshal(event) //переводим в ЖИСОН байты
	if err != nil {
		return fmt.Errorf("marshal event to json fail, %s", err.Error())
	}
	msg := &sarama.ProducerMessage{ //Создаём сообщение для Kafka. Указываем топик (берём из поля структуры) и значение — байты, обёрнутые в ByteEncoder
		Topic: k.topic,
		Value: sarama.ByteEncoder(bytes),
	}
	partition, offset, err := k.producer.SendMessage(msg) //Возвращает номер партиции, смещение (offset) внутри партиции и ошибку.
	if err != nil {
		return fmt.Errorf("send message fail, %s", err.Error())
	}
	k.logger.Info("Сообщение улетело!",
		zap.String("topic", k.topic),
		zap.Int32("partition", partition),
		zap.Int64("offset", offset),
	)
	return nil
}
func (k *KafkaProducer) SendRandomBatсh() error {
	n := rand.Intn(101) + 100
	for i := 0; i < n; i++ {
		event := core.Event{
			TypeID:  "random",
			Message: fmt.Sprintf("сообщение %d из %d", i+1, n),
		}
		if err := k.SendEvent(event); err != nil {
			return fmt.Errorf("send event to kafka fail, %w", err.Error())
		}
	}
	return nil
}
func (k *KafkaProducer) Close() error {
	return k.producer.Close()
}
