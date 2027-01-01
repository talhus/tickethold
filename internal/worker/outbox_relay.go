package worker

import (
	"context"
	"fmt"
	"log"
	"tickethold/internal/domain"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

// OutboxRelay polls pending outbox_events and publishes them reliably to RabbitMQ.
type OutboxRelay struct {
	pool      *pgxpool.Pool
	channel   *amqp.Channel
	interval  time.Duration
	batch     int
	rabbitURL string
	conn      *amqp.Connection
}

// NewOutboxRelay constructs an OutboxRelay worker.
func NewOutboxRelay(pool *pgxpool.Pool, rabbitURL string, interval time.Duration, batch int) *OutboxRelay {
	return &OutboxRelay{
		pool:      pool,
		rabbitURL: rabbitURL,
		interval:  interval,
		batch:     batch,
	}
}

// id, topic, payload, status, retry_count, created_at, published_at
// Start runs the relay loop until ctx is cancelled.
func (r *OutboxRelay) Start(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			r.closeConn()
			return
		case <-ticker.C:
			if err := r.processBatch(ctx); err != nil {
				log.Printf("process batch error: %v", err)
			}
		}
	}

}

func (r *OutboxRelay) ensureChannel() error {
	if r.channel != nil && !r.channel.IsClosed() && r.conn != nil && !r.conn.IsClosed() {
		return nil
	}
	//close old conection and channel
	r.closeConn()
	//open new conn and channel
	conn, err := amqp.Dial(r.rabbitURL)
	if err != nil {
		return err
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return err
	}

	_, err = ch.QueueDeclare("ticket.paid", true, false, false, false, nil)
	if err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return err
	}
	r.channel = ch
	r.conn = conn
	return nil

}

func (r *OutboxRelay) processBatch(ctx context.Context) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var events []domain.OutboxEvent
	query := `SELECT id, topic, payload, status, retry_count, created_at, published_at from outbox_events WHERE status=$1 ORDER BY created_at LIMIT $2 FOR UPDATE SKIP LOCKED`
	rows, err := tx.Query(ctx, query, domain.StatusPending, r.batch)
	if err != nil {
		return err
	}
	for rows.Next() {
		var event domain.OutboxEvent
		err := rows.Scan(
			&event.ID,
			&event.Topic,
			&event.Payload,
			&event.Status,
			&event.RetryCount,
			&event.CreatedAt,
			&event.PublishedAt,
		)
		if err != nil {
			return err
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	if len(events) == 0 {
		return nil
	}

	for _, event := range events {
		if err := r.publishEvent(ctx, event); err != nil {
			query := `UPDATE outbox_events SET retry_count = retry_count + 1 WHERE id = $1`
			if _, err := tx.Exec(ctx, query, event.ID); err != nil {
				return err
			}
			continue
		}
		query = `UPDATE outbox_events SET status = $1, published_at = $2 WHERE id = $3`
		_, err = tx.Exec(ctx, query, domain.StatusPublished, time.Now().UTC(), event.ID)
		if err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// close conn
func (r *OutboxRelay) closeConn() {
	if r.channel != nil {
		_ = r.channel.Close()
	}
	if r.conn != nil {
		_ = r.conn.Close()
	}
	r.channel = nil
	r.conn = nil
}

func (r *OutboxRelay) publishEvent(ctx context.Context, event domain.OutboxEvent) error {
	if err := r.ensureChannel(); err != nil {
		return fmt.Errorf("failed to ensure rabbitmq channel: %w", err)
	}
	if err := r.channel.PublishWithContext(ctx, "", event.Topic, false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		MessageId:    event.ID.String(),
		ContentType:  "application/json",
		Body:         event.Payload,
	}); err != nil {
		return fmt.Errorf("failed to publish event: %w", err)
	}
	return nil
}
