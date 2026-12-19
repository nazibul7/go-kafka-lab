package main

import (
	"context"
	"fmt"
	"kafka-lab/internal/config"
	"kafka-lab/internal/events"
	"kafka-lab/internal/producer"
	"log"
	"time"
)

func run() error {
	cfg, err := config.NewConfig()
	if err != nil {
		return err
	}

	kafkaProducer, err := producer.NewKafkaProducer(cfg)
	if err != nil {
		return err
	}
	defer kafkaProducer.Close()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)
	defer cancel()

	for i := 0; i < 10; i++ {
		event := events.BankingEvent{
			EventID:     fmt.Sprintf("deposit-%d", i+1),
			Type:        "deposit",
			AccountID:   101,
			AmountCents: 50000,
			OccurredAt:  time.Now().UTC(),
		}

		if err := kafkaProducer.Publish(ctx, event); err != nil {
			return fmt.Errorf("publish event: %w", err)
		}
		log.Printf("Published event: %s", event.EventID)
	}
	
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
