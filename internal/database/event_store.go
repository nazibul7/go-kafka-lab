package database

import (
	"context"
	"database/sql"
	"fmt"
	"kafka-lab/internal/events"
)

func ProcessEvents(ctx context.Context, db *sql.DB, event events.BankingEvent) (bool, error) {
	query := `INSERT INTO processed_events (event_id) VALUES
			  ($1) ON CONFLICT (event_id) DO NOTHING`

	result, err := db.ExecContext(ctx, query, event.EventID)

	if err != nil {
		return false, fmt.Errorf("insert processed event: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("get affected rows: %w", err)
	}

	return rowsAffected == 1, nil
}
