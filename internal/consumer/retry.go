// package consumer

// import (
// 	"context"
// 	"time"
// )

// func RetryProcess(ctx context.Context, operation func() (bool, error)) (bool, error) {
// 	const maxAttempt = 3
// 	const baseDelay = 1000 * time.Millisecond

// 	var lastErr error

// 	for attempt := 1; attempt <= maxAttempt; attempt++ {
// 		if err := ctx.Err(); err != nil {
// 			return false, err
// 		}

// 		processed, err := operation()

// 		if err == nil {
// 			return processed, nil
// 		}

// 		lastErr = err

// 		if !IsRetryable(err) {
// 			return false, lastErr
// 		}

// 		if attempt == maxAttempt {
// 			break
// 		}

// 		delay := baseDelay << (attempt - 1)

// 		select {
// 		case <-ctx.Done():
// 			return false, ctx.Err()
// 		case <-time.After(delay):
// 		}
// 	}
// 	return false, lastErr
// }

package consumer

import (
	"context"
	"log"
	"time"
)

func RetryProcess(ctx context.Context, operation func() (bool, error)) (bool, error) {
	const maxAttempt = 3
	const baseDelay = 1 * time.Second

	var lastErr error

	for attempt := 1; attempt <= maxAttempt; attempt++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		processed, err := operation()

		if err == nil {
			log.Printf("Operation succeeded on attempt %d/%d", attempt, maxAttempt)
			return processed, nil
		}

		lastErr = err

		if !IsRetryable(err) {
			log.Printf("Attempt %d/%d failed with non-retryable error: %v",
				attempt, maxAttempt, err)
			return false, lastErr
		}

		if attempt == maxAttempt {
			log.Printf("Operation failed after %d attempts: %v", maxAttempt, err)
			break
		}

		delay := baseDelay << (attempt - 1)

		log.Printf("Attempt %d/%d failed: %v. Retrying in %v",
			attempt, maxAttempt, err, delay)

		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(delay):
		}
	}

	return false, lastErr
}
