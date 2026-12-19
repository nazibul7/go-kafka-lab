package consumer

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/lib/pq"
)

func TestRetryProcess(t *testing.T) {
	ctx := context.Background()

	attempts := 0
	operation := func() (bool, error) {
		attempts++

		if attempts < 3 {
			return false, &pq.Error{
				Code: "40P01", // deadlock_detected
			}
		}
		return true, nil
	}

	processed, err := RetryProcess(ctx, operation)

	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if !processed {
		t.Fatal("expected processed to be true")
	}

	if attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts)
	}
}

func TestIsRetryable(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		retryable bool
	}{
		{
			name:      "deadlock",
			err:       &pq.Error{Code: "40P01"},
			retryable: true,
		},
		{
			name:      "serialization failure",
			err:       &pq.Error{Code: "40001"},
			retryable: true,
		},
		{
			name:      "unique violation",
			err:       &pq.Error{Code: "23505"},
			retryable: false,
		},
		{
			name:      "wrapped deadlock",
			err:       fmt.Errorf("database operation failed: %w", &pq.Error{Code: "40P01"}),
			retryable: true,
		},
		{
			name:      "context canceled",
			err:       context.Canceled,
			retryable: false,
		},
		{
			name:      "ordinary error",
			err:       errors.New("something went wrong"),
			retryable: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := IsRetryable(tt.err)

			if got != tt.retryable {
				t.Errorf("IsRetryable() = %v, want %v", got, tt.retryable)
			}
		})
	}
}
