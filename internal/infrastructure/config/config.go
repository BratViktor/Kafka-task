package config

import (
	"fmt"
	"github.com/spf13/viper"
)

type Config struct {
	Kafka KafkaConfig `mapstructure:"kafka"`
}

type KafkaConfig struct {
	Brokers  []string       `mapstructure:"brokers"`
	Topic    string         `mapstructure:"topic"`
	Version  string         `mapstructure:"version"` // версия Kafka API, например "3.0.0"
	Producer ProducerConfig `mapstructure:"producer"`
	Consumer ConsumerConfig `mapstructure:"consumer"`
}

type ProducerConfig struct {
	BatchSize              int    `mapstructure:"batch_size"`
	RequiredAcks           int16  `mapstructure:"required_acks"`
	Compression            string `mapstructure:"compression"`
	MaxRetries             int    `mapstructure:"max_retries"`
	DelayBetweenMessagesMs int    `mapstructure:"delay_between_messages_ms"`
}

type ConsumerConfig struct {
	GroupID                  string `mapstructure:"group_id"`
	InitialOffset            string `mapstructure:"initial_offset"`
	SessionTimeoutSeconds    int    `mapstructure:"session_timeout_seconds"`
	MaxProcessingTimeSeconds int    `mapstructure:"max_processing_time_seconds"`
}

func Load(path string) (*Config, error) {
	viper.SetConfigFile(path)
	viper.SetConfigType("yaml")

	if err := viper.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("failed to read config: %w", err)
	}

	var cfg Config
	if err := viper.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	return &cfg, nil
}
