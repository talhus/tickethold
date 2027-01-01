package reservation

import (
	"context"
	"errors"
	"log"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"tickethold/internal/domain"
	"tickethold/internal/security"
)

// CreateReservationInput holds validated request data for creating a reservation.
type CreateReservationInput struct {
	EventID        uuid.UUID
	UserID         string
	UserEmail      string
	Seats          int
	IdempotencyKey string
}

// Service manages ticket reservations and live seat-availability broadcasts.
type Service struct {
	pool       *pgxpool.Pool
	redis      *redis.Client
	instanceID string
	cipher     *security.TicketCipher
}

var (
	ErrEventNotFound       = errors.New("event not found")
	ErrInsufficientSeats   = errors.New("insufficient seats")
	ErrInvalidInput        = errors.New("invalid input")
	ErrServicesUnavailable = errors.New("services unavailable")
	ErrReservationNotFound = errors.New("reservation not found")
)

// NewService constructs a reservation Service.
func NewService(pool *pgxpool.Pool, redisClient *redis.Client, instanceID string, cipher *security.TicketCipher) *Service {
	return &Service{
		pool:       pool,
		redis:      redisClient,
		instanceID: instanceID,
		cipher:     cipher,
	}
}

// Create reserves seats atomically inside a PostgreSQL transaction.
func (s *Service) Create(ctx context.Context, input CreateReservationInput) (*domain.Reservation, error) {
	if s == nil || s.pool == nil || s.cipher == nil {
		return nil, ErrServicesUnavailable
	}
	if input.Seats <= 0 || input.UserID == "" || input.UserEmail == "" || input.IdempotencyKey == "" || input.EventID == uuid.Nil {
		return nil, ErrInvalidInput
	}
	reservation, err := s.getByIdempotencyKey(ctx, input.IdempotencyKey)
	// if the reservation already exists, return it
	if err == nil && reservation != nil {
		if reservation.UserID != input.UserID {
			return nil, ErrReservationNotFound
		}
		return reservation, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	// generate random ticket code and encrypt it
	enc, err := s.cipher.EncryptTicketCode("TKT-" + uuid.NewString())
	if err != nil {
		return nil, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	query := `SELECT available_seats FROM events WHERE id=$1 FOR UPDATE`
	var availableSeats int
	err = tx.QueryRow(ctx, query, input.EventID).Scan(&availableSeats)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrEventNotFound
		}
		return nil, err
	}
	if availableSeats < input.Seats {
		return nil, ErrInsufficientSeats
	}
	query = `UPDATE events SET available_seats=available_seats - $1 WHERE id=$2 RETURNING available_seats`
	var remainingSeats int
	err = tx.QueryRow(ctx, query, input.Seats, input.EventID).Scan(&remainingSeats)
	if err != nil {
		return nil, err
	}
	//insert

	var res domain.Reservation
	query = `INSERT INTO reservations (event_id,user_id,user_email,seats,status,idempotency_key,expires_at,encrypted_ticket_code) VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id, event_id,user_id,user_email,seats,status,created_at,updated_at,idempotency_key,expires_at,encrypted_ticket_code`
	err = tx.QueryRow(ctx, query, input.EventID, input.UserID, input.UserEmail, input.Seats, domain.StatusHeld, input.IdempotencyKey, time.Now().UTC().Add(5*time.Minute), enc).Scan(
		&res.ID,
		&res.EventID,
		&res.UserID,
		&res.UserEmail,
		&res.Seats,
		&res.Status,
		&res.CreatedAt,
		&res.UpdatedAt,
		&res.IdempotencyKey,
		&res.ExpiresAt,
		&res.EncryptedTicketCode,
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			tx.Rollback(ctx)
			//3.
			res, err := s.getByIdempotencyKey(ctx, input.IdempotencyKey)
			if err != nil {
				return nil, err
			}
			if res.UserID != input.UserID {
				return nil, ErrReservationNotFound
			}
			return res, nil
		}
		return nil, err
	}
	err = tx.Commit(ctx)
	if err != nil {
		return nil, err
	}
	if s.redis != nil {
		err := s.redis.Publish(ctx, "event:"+input.EventID.String()+":seats", strconv.Itoa(remainingSeats)).Err()
		if err != nil {
			log.Printf("failed to publish remaining seats count: %v", err)
		}
	}
	return &res, nil
}

// GetByID fetches a reservation by its UUID.
func (s *Service) GetByID(ctx context.Context, id uuid.UUID, authUserID string) (*domain.Reservation, error) {
	if s == nil || s.pool == nil || s.cipher == nil {
		return nil, ErrServicesUnavailable
	}
	if id == uuid.Nil || authUserID == "" {
		return nil, ErrInvalidInput
	}
	query := `SELECT id, event_id,user_id,user_email,seats,status,created_at,updated_at,idempotency_key,expires_at,encrypted_ticket_code FROM reservations WHERE id=$1 AND user_id=$2`
	var res domain.Reservation
	err := s.pool.QueryRow(ctx, query, id, authUserID).Scan(&res.ID, &res.EventID, &res.UserID, &res.UserEmail, &res.Seats, &res.Status, &res.CreatedAt, &res.UpdatedAt, &res.IdempotencyKey, &res.ExpiresAt, &res.EncryptedTicketCode)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrReservationNotFound
		}
		return nil, err
	}
	if res.EncryptedTicketCode != nil {
		dec, err := s.cipher.DecryptTicketCode(*res.EncryptedTicketCode)
		if err != nil {
			return nil, err
		}
		res.TicketCode = &dec
	}
	return &res, nil
}

// SubscribeSeatUpdates subscribes to live seat count changes for an event via Redis Pub/Sub.
func (s *Service) SubscribeSeatUpdates(ctx context.Context, eventID uuid.UUID) (<-chan string, error) {
	if s == nil || s.redis == nil {
		return nil, ErrServicesUnavailable
	}
	pubsub := s.redis.Subscribe(ctx, "event:"+eventID.String()+":seats")
	out := make(chan string, 16)
	ch := pubsub.Channel()
	go func() {
		defer pubsub.Close()
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				select {
				case out <- msg.Payload:
				default:
				}

			}
		}
	}()
	return out, nil
}

func (s *Service) getByIdempotencyKey(ctx context.Context, key string) (*domain.Reservation, error) {
	query := `SELECT id,event_id,user_id,user_email,seats,status,created_at,updated_at,idempotency_key,expires_at,encrypted_ticket_code FROM reservations WHERE idempotency_key=$1`
	var data domain.Reservation
	err := s.pool.QueryRow(ctx, query, key).Scan(
		&data.ID,
		&data.EventID,
		&data.UserID,
		&data.UserEmail,
		&data.Seats,
		&data.Status,
		&data.CreatedAt,
		&data.UpdatedAt,
		&data.IdempotencyKey,
		&data.ExpiresAt,
		&data.EncryptedTicketCode,
	)
	if err != nil {
		return nil, err
	}
	return &data, nil
}
