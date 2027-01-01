package worker

import (
	"context"
	"log"
	"strconv"
	"tickethold/internal/domain"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type minReservation struct {
	ID      uuid.UUID
	EventID uuid.UUID
	Seat    int
}

// ExpiryWorker finds overdue HELD reservations, marks them EXPIRED, and returns their seats.
type ExpiryWorker struct {
	pool     *pgxpool.Pool
	redis    *redis.Client
	interval time.Duration
	batch    int
}

// NewExpiryWorker constructs an ExpiryWorker.
func NewExpiryWorker(pool *pgxpool.Pool, redisClient *redis.Client, interval time.Duration, batch int) *ExpiryWorker {
	return &ExpiryWorker{
		pool:     pool,
		redis:    redisClient,
		interval: interval,
		batch:    batch,
	}
}

// events: id, name, available_seats, price_cents, created_at
// reservations: id, event_id, user_id, user_email, seats, status, idempotency_key, encrypted_ticket_code, expires_at, created_at, updated_at
func (w *ExpiryWorker) Start(ctx context.Context) {
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.processBatch(ctx); err != nil {
				log.Printf("Error processing batch: %v", err)
			}
		}

	}
}

func (w *ExpiryWorker) processBatch(ctx context.Context) error {
	//first we need to find the events with expired reservations
	query := `SELECT DISTINCT event_id FROM reservations WHERE status = $1 AND expires_at < now() LIMIT $2`
	rows, err := w.pool.Query(ctx, query, domain.StatusHeld, w.batch)
	if err != nil {
		return err
	}

	expiredEventIDs := make([]uuid.UUID, 0, w.batch)
	for rows.Next() {
		var eventID uuid.UUID
		if err := rows.Scan(&eventID); err != nil {
			rows.Close()
			return err
		}
		expiredEventIDs = append(expiredEventIDs, eventID)
	}
	if rows.Err() != nil {
		rows.Close()
		return rows.Err()
	}
	rows.Close()

	if len(expiredEventIDs) == 0 {
		return nil
	}

	//if there is expired reservations in the batch, we need to release the seats
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	//get the events
	query = `SELECT id FROM events WHERE id = ANY($1) ORDER BY id FOR UPDATE`
	_, err = tx.Exec(ctx, query, expiredEventIDs)
	if err != nil {
		return err
	}

	//get reservations' table datas which has held status
	query = `SELECT id,event_id,seats FROM reservations WHERE event_id=ANY($1) AND status=$2 AND expires_at <=now() ORDER BY id LIMIT $3 FOR UPDATE`
	rows, err = tx.Query(ctx, query, expiredEventIDs, domain.StatusHeld, w.batch)
	if err != nil {
		return err
	}

	heldSeats := make([]minReservation, 0)
	for rows.Next() {
		var res minReservation
		if err := rows.Scan(
			&res.ID,
			&res.EventID,
			&res.Seat,
		); err != nil {
			rows.Close()
			return err
		}
		heldSeats = append(heldSeats, res)
	}
	if rows.Err() != nil {
		rows.Close()
		return rows.Err()
	}
	rows.Close()

	if len(heldSeats) == 0 {
		return nil
	}

	heldIDs := make([]uuid.UUID, 0, len(heldSeats))
	refunds := make(map[uuid.UUID]int)
	for _, res := range heldSeats {
		heldIDs = append(heldIDs, res.ID)
		refunds[res.EventID] += res.Seat
	}

	query = `UPDATE reservations SET status=$1,updated_at=now() WHERE id = ANY($2) AND status=$3`
	_, err = tx.Exec(ctx, query, domain.StatusExpired, heldIDs, domain.StatusHeld)
	if err != nil {
		return err
	}

	var updatedSeats = make(map[uuid.UUID]int)
	for eventID, seats := range refunds {
		query = `UPDATE events SET available_seats=available_seats + $1 WHERE id=$2 RETURNING available_seats`
		var returnSeats int
		err := tx.QueryRow(ctx, query, seats, eventID).Scan(&returnSeats)
		if err != nil {
			return err
		}
		updatedSeats[eventID] = returnSeats
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}
	if w.redis != nil {
		for eventID, avail := range updatedSeats {
			if err := w.redis.Publish(ctx, "event:"+eventID.String()+":seats", strconv.Itoa(avail)).Err(); err != nil {
				log.Printf("error publishing seats change to redis: %v", err)
			}
		}
	}
	return nil
}
