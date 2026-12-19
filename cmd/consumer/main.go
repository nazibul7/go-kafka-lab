package main

import (
	"context"
	"fmt"
	"kafka-lab/internal/config"
	"kafka-lab/internal/consumer"
	"kafka-lab/internal/database"
	"kafka-lab/internal/events"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func run() error {
	cfg, err := config.NewConfig()
	if err != nil {
		return err
	}

	kafkaConsumer, err := consumer.NewKafkaConsumer(cfg)
	if err != nil {
		return err
	}
	defer kafkaConsumer.Close()

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	defer stop()

	dbURL := os.Getenv("DB_URL")
	db, err := database.NewDB(dbURL)
	if err != nil {
		return err
	}
	defer db.Close()

	return kafkaConsumer.Consume(ctx, db, func(ctx context.Context, event events.BankingEvent) error {

		processed, err := consumer.RetryProcess(ctx, func() (bool, error) {
			return database.ProcessEvents(ctx, db, event)
		})

		if err != nil {	
			return fmt.Errorf("process event %s: %w", event.EventID, err)
		}

		if !processed {
			log.Printf("Duplicate event ignored: %s", event.EventID)
			return nil
		}

		log.Printf(
			"Received event_id=%s type=%s account_id=%d amount_cents=%d",
			event.EventID,
			event.Type,
			event.AccountID,
			event.AmountCents,
		)
		return nil
	})

	// Here anyone could think that main goroutine is waiting to be listen for SIGINT or SIGTERM signal and
	// as well as consuming message. But our main goroutine is NOT sitting and waiting for a signal.
	// It is consuming messages. Go's os/signal package handles signal notification asynchronously it known by
	// main because context. There are goroutines involved, but Go's standard library manages them for you.
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
