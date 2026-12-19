
package events

import "time"

type BankingEvent struct {
    EventID     string    `json:"event_id"`
    Type        string    `json:"type"`
    AccountID   int64     `json:"account_id"`
    AmountCents int64     `json:"amount_cents"`
    OccurredAt  time.Time `json:"occurred_at"`
}
