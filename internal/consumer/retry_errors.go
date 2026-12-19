package consumer

import (
	"context"
	"errors"
	"net"

	"github.com/lib/pq"
)

func IsRetryable(err error) bool {
	if err == nil {
		return false
	}

	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return false
	}

	// Network errors such as connection reset or temporary connection failures
	// may be transient, so allow RetryProcess to retry the database operation.
	// Retries are bounded by maxAttempt and exponential backoff.
	var netErr *net.OpError
	if errors.As(err, &netErr) {
		return true
	}

	// PostgreSQL-specific errors.
	var pqErr *pq.Error

	if !errors.As(err, &pqErr) {
		return false
	}

	switch pqErr.Code {
	case "40001": // serialization_failure
		return true
	case "40P01": // deadlock_detected
		return true
	case "55P03": // lock_not_available
		return true
	case "53300": // too_many_connections
		return true
	}

	return false
}
