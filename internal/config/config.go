package config

import (
	"errors"
	"os"

	"github.com/joho/godotenv"
)

type Config struct {
	KafkaBroker        string
	KafkaTopic         string
	KafkaConsumerGroup string
}

func NewConfig() (*Config, error) {
	// 1. Load the .env file right here before reading variables.
	// We use godotenv.Load() which looks for a ".env" file in the current working directory.
	// We can choose to ignore the error or log it as a warning, because in production
	// (like Docker/Kubernetes), the variables will be injected by the OS directly without a .env file.
	if err := godotenv.Load(); err != nil {
		return nil, errors.New("No .env file found, reading directly from OS environment")
	}

	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		return nil, errors.New("kafka broker is missing")
	}

	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		return nil, errors.New("kafka topic is missing")
	}

	group := os.Getenv("KAFKA_CONSUMER_GROUP")
	if group == "" {
		return nil, errors.New("kafka group is missing")
	}

	return &Config{
		KafkaBroker: broker,
		KafkaTopic:  topic,
		KafkaConsumerGroup: group,
	}, nil
}
