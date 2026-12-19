package consumer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"kafka-lab/internal/config"
	"kafka-lab/internal/events"

	"github.com/segmentio/kafka-go"
)

type KafkaConsumer struct {
	reader *kafka.Reader
}

func NewKafkaConsumer(cfg *config.Config) (*KafkaConsumer, error) {
	if cfg == nil {
		return nil, fmt.Errorf("Kafka config is nil")
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{cfg.KafkaBroker},
		Topic:    cfg.KafkaTopic,
		GroupID:  cfg.KafkaConsumerGroup,
		MinBytes: 1,
		MaxBytes: 10e6,
	})

	return &KafkaConsumer{
		reader: reader,
	}, nil
}

func (c *KafkaConsumer) Consume(ctx context.Context, db *sql.DB, handle func(context.Context, events.BankingEvent) error) error {
	if handle == nil {
		return fmt.Errorf("event handler is required")
	}

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return ctx.Err()
			}
			return fmt.Errorf("fetch Kafka message: %w", err)
		}
		var event events.BankingEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			return fmt.Errorf("decode Kafka message at offset %d: %w", msg.Offset, err)
		}

		if err := handle(ctx, event); err != nil {
			return fmt.Errorf("handle event %s: %w", event.EventID, err)
		}

		// if event.EventID=="deposit-4"{
		// 	return fmt.Errorf("commit err at deposit-4")
		// }

		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			return fmt.Errorf("commit offset %d: %w", msg.Offset, err)
		}
	}
}

func (c *KafkaConsumer) Close() error {
	return c.reader.Close()
}
