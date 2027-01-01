package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"tickethold/internal/domain"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

var (
	ErrInvalidSignature    = errors.New("invalid signature")
	ErrTimeStampExpired    = errors.New("timestamp expired")
	ErrReservationNotFound = errors.New("reservation not found")
)

// PaymentWebhookPayload represents the incoming payment confirmation JSON body.
type PaymentWebhookPayload struct {
	WebhookID     string    `json:"webhook_id"`
	ReservationID uuid.UUID `json:"reservation_id"`
	AmountCents   int64     `json:"amount_cents"`
	Status        string    `json:"status"`
}

// Service verifies and processes payment webhooks atomically.
type Service struct {
	pool          *pgxpool.Pool
	redis         *redis.Client
	webhookSecret string
}

// NewService constructs a webhook Service.
func NewService(pool *pgxpool.Pool, redisClient *redis.Client, webhookSecret string) *Service {
	return &Service{
		pool:          pool,
		redis:         redisClient,
		webhookSecret: webhookSecret,
	}
}

// VerifySignature validates the HMAC-SHA256 signature and timestamp replay window.
func (s *Service) VerifySignature(rawBody []byte, signatureHeader, timestampHeader string, now time.Time) error {
	//guards
	if s == nil {
		return errors.New("webhook service is nil")
	}
	if s.webhookSecret == "" {
		return errors.New("webhook secret is empty")
	}
	if timestampHeader == "" {
		return errors.New("timestamp header is empty")
	}
	if signatureHeader == "" {
		return errors.New("signature header is empty")
	}

	stamp, err := strconv.ParseInt(timestampHeader, 10, 64)
	if err != nil {
		return err
	}
	ts := time.Unix(stamp, 0)
	if now.Sub(ts).Abs() > time.Minute*5 {
		return ErrTimeStampExpired
	}

	h := hmac.New(sha256.New, []byte(s.webhookSecret))
	h.Write([]byte(timestampHeader))
	h.Write([]byte("."))
	h.Write(rawBody)

	expectedHex := hex.EncodeToString(h.Sum(nil))
	if !hmac.Equal([]byte(expectedHex), []byte(signatureHeader)) {
		return ErrInvalidSignature
	}

	return nil
}

// ProcessPayment marks a reservation PAID and writes an outbox event in a single transaction.
func (s *Service) ProcessPayment(ctx context.Context, payload PaymentWebhookPayload) error {
	if s == nil {
		return errors.New("webhook service is nil")
	}
	if s.pool == nil {
		return errors.New("invalid pool")
	}
	if payload.WebhookID == "" {
		return errors.New("nil webhookid")
	}
	if payload.ReservationID == uuid.Nil {
		return errors.New("nil reservation id")
	}

	//logic
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	//step 1
	query := `INSERT INTO processed_webhooks(webhook_id) VALUES ($1) ON CONFLICT (webhook_id) DO NOTHING`
	row, err := tx.Exec(ctx, query, payload.WebhookID)
	if err != nil {
		return err
	}

	if row.RowsAffected() == 0 {
		return nil
	}

	//step2
	query = `UPDATE reservations SET status = $1, updated_at = now() WHERE id=$2 AND status=$3`
	row, err = tx.Exec(ctx, query, domain.StatusPaid, payload.ReservationID, domain.StatusHeld)
	if err != nil {
		return err
	}

	if row.RowsAffected() == 0 {
		return ErrReservationNotFound
	}

	jsPayload, err := json.Marshal(&payload)
	if err != nil {
		return err
	}

	query = `INSERT INTO outbox_events (topic, payload, status) VALUES ($1, $2, $3)`
	_, err = tx.Exec(ctx, query, "ticket.paid", jsPayload, domain.StatusPending)
	if err != nil {
		return err
	}
	err = tx.Commit(ctx)
	if err != nil {
		return err
	}

	return nil
}
