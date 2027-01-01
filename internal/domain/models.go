package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Reservation status constants.
const (
	StatusHeld    = "HELD"
	StatusPaid    = "PAID"
	StatusExpired = "EXPIRED"
)

// Outbox event status constants.
const (
	StatusPending   = "PENDING"
	StatusPublished = "PUBLISHED"
)

// Event represents a ticketed event with a finite seat pool.
type Event struct {
	ID             uuid.UUID `json:"id"`
	Name           string    `json:"name"`
	AvailableSeats int       `json:"available_seats"`
	PriceCents     int64     `json:"price_cents"`
	CreatedAt      time.Time `json:"created_at"`
}

// Reservation represents a user's seat hold or completed purchase.
type Reservation struct {
	ID                  uuid.UUID `json:"id"`
	EventID             uuid.UUID `json:"event_id"`
	UserID              string    `json:"user_id"`
	UserEmail           string    `json:"user_email"`
	Seats               int       `json:"seats"`
	Status              string    `json:"status"`
	IdempotencyKey      string    `json:"idempotency_key"`
	TicketCode          *string   `json:"ticket_code,omitempty"`
	EncryptedTicketCode *string   `json:"-"`
	ExpiresAt           time.Time `json:"expires_at"`
	CreatedAt           time.Time `json:"created_at"`
	UpdatedAt           time.Time `json:"updated_at"`
}

// OutboxEvent represents a domain event persisted transactionally for async publishing.
type OutboxEvent struct {
	ID          uuid.UUID       `json:"id"`
	Topic       string          `json:"topic"`
	Payload     json.RawMessage `json:"payload"`
	Status      string          `json:"status"`
	RetryCount  int             `json:"retry_count"`
	CreatedAt   time.Time       `json:"created_at"`
	PublishedAt *time.Time      `json:"published_at,omitempty"`
}

// ProcessedWebhook records webhook IDs already handled to enforce idempotency.
type ProcessedWebhook struct {
	WebhookID  string    `json:"webhook_id"`
	ReceivedAt time.Time `json:"received_at"`
}
