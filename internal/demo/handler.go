package demo

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const seededEventID = "11111111-1111-1111-1111-111111111111"

// Handler serves local-only helper endpoints for the Live Demo Console UI.
// Core reservation, IDOR, rate-limit, and SSE actions are called directly by the browser.
type Handler struct {
	pool          *pgxpool.Pool
	redis         *redis.Client
	webhookSecret string
	apiBaseURL    string
	instanceID    string
	client        *http.Client
}

// NewHandler constructs a demo Handler.
func NewHandler(pool *pgxpool.Pool, redisClient *redis.Client, webhookSecret, port, instanceID string) *Handler {
	return &Handler{
		pool:          pool,
		redis:         redisClient,
		webhookSecret: webhookSecret,
		apiBaseURL:    "http://127.0.0.1:" + port,
		instanceID:    instanceID,
		client:        &http.Client{Timeout: 5 * time.Second},
	}
}

// RegisterRoutes attaches demo endpoints under the provided router group.
// State stays light and read-only; reset and webhook simulation share a stricter rate limit.
func (h *Handler) RegisterRoutes(rg *gin.RouterGroup, demoActionLimiter gin.HandlerFunc) {
	rg.GET("/state", h.GetState)
	rg.POST("/reset", demoActionLimiter, h.Reset)
	rg.POST("/webhooks/simulate", demoActionLimiter, h.SimulateWebhook)
}

type recentReservation struct {
	ID        string    `json:"id"`
	UserID    string    `json:"user_id"`
	Seats     int       `json:"seats"`
	Status    string    `json:"status"`
	ExpiresAt time.Time `json:"expires_at"`
}

// GetState returns a compact snapshot of database counters for the UI dashboard.
func (h *Handler) GetState(c *gin.Context) {
	ctx := c.Request.Context()

	var eventName string
	var availableSeats int
	var priceCents int64
	if err := h.pool.QueryRow(ctx,
		`SELECT name, available_seats, price_cents FROM events WHERE id = $1`,
		seededEventID,
	).Scan(&eventName, &availableSeats, &priceCents); err != nil {
		log.Printf("demo state event query failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to load event"})
		return
	}

	var held, paid, expired int
	_ = h.pool.QueryRow(ctx, `
		SELECT
			COUNT(*) FILTER (WHERE status = 'HELD'),
			COUNT(*) FILTER (WHERE status = 'PAID'),
			COUNT(*) FILTER (WHERE status = 'EXPIRED')
		FROM reservations WHERE event_id = $1`,
		seededEventID,
	).Scan(&held, &paid, &expired)

	var outboxPending, outboxPublished, maxRetry int
	_ = h.pool.QueryRow(ctx, `
		SELECT
			COUNT(*) FILTER (WHERE status = 'PENDING'),
			COUNT(*) FILTER (WHERE status = 'PUBLISHED'),
			COALESCE(MAX(retry_count), 0)
		FROM outbox_events`,
	).Scan(&outboxPending, &outboxPublished, &maxRetry)

	var processedWebhooks int
	_ = h.pool.QueryRow(ctx, `SELECT COUNT(*) FROM processed_webhooks`).Scan(&processedWebhooks)

	rows, err := h.pool.Query(ctx, `
		SELECT id::text, user_id, seats, status, expires_at
		FROM reservations
		WHERE event_id = $1
		ORDER BY created_at DESC
		LIMIT 6`,
		seededEventID,
	)
	recent := make([]recentReservation, 0, 6)
	if err == nil {
		for rows.Next() {
			var r recentReservation
			if scanErr := rows.Scan(&r.ID, &r.UserID, &r.Seats, &r.Status, &r.ExpiresAt); scanErr == nil {
				recent = append(recent, r)
			}
		}
		rows.Close()
	}

	c.JSON(http.StatusOK, gin.H{
		"instance_id": h.instanceID,
		"event": gin.H{
			"id":              seededEventID,
			"name":            eventName,
			"available_seats": availableSeats,
			"price_cents":     priceCents,
		},
		"reservations": gin.H{
			"held":    held,
			"paid":    paid,
			"expired": expired,
			"recent":  recent,
		},
		"outbox": gin.H{
			"pending":    outboxPending,
			"published":  outboxPublished,
			"max_retry":  maxRetry,
		},
		"processed_webhooks": processedWebhooks,
	})
}

// Reset clears demo rows, restores the seeded event to 5 seats, and broadcasts over Redis.
func (h *Handler) Reset(c *gin.Context) {
	ctx := c.Request.Context()

	queries := []string{
		`DELETE FROM outbox_events`,
		`DELETE FROM processed_webhooks`,
		`DELETE FROM reservations WHERE event_id = '` + seededEventID + `'`,
		`UPDATE events SET available_seats = 5 WHERE id = '` + seededEventID + `'`,
	}
	for _, q := range queries {
		if _, err := h.pool.Exec(ctx, q); err != nil {
			log.Printf("demo reset failed: %v", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "reset failed"})
			return
		}
	}

	if h.redis != nil {
		_ = h.redis.Publish(ctx, "event:"+seededEventID+":seats", "5").Err()
	}
	c.JSON(http.StatusOK, gin.H{"status": "reset", "available_seats": 5})
}

type simulateWebhookRequest struct {
	Mode          string `json:"mode" binding:"required,oneof=valid tampered expired duplicate"`
	ReservationID string `json:"reservation_id" binding:"required"`
}

// SimulateWebhook signs webhooks server-side so the browser never handles WEBHOOK_SECRET,
// then fires them against the real POST /webhooks/payment endpoint.
func (h *Handler) SimulateWebhook(c *gin.Context) {
	var req simulateWebhookRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid mode or reservation_id"})
		return
	}

	webhookID := "wh-demo-" + uuid.NewString()[:8]
	validBody, _ := json.Marshal(map[string]any{
		"webhook_id":     webhookID,
		"reservation_id": req.ReservationID,
		"amount_cents":   4900,
		"status":         "succeeded",
	})

	nowTS := time.Now().UTC().Unix()

	switch req.Mode {
	case "valid":
		sig, ts := h.sign(nowTS, validBody)
		status, body := h.sendWebhook(validBody, sig, ts)
		c.JSON(http.StatusOK, gin.H{"mode": req.Mode, "webhook_id": webhookID, "statuses": []int{status}, "response": body})

	case "tampered":
		tamperedBody, _ := json.Marshal(map[string]any{
			"webhook_id":     webhookID,
			"reservation_id": req.ReservationID,
			"amount_cents":   1,
			"status":         "succeeded",
		})
		sig, ts := h.sign(nowTS, validBody)
		status, body := h.sendWebhook(tamperedBody, sig, ts)
		c.JSON(http.StatusOK, gin.H{"mode": req.Mode, "webhook_id": webhookID, "statuses": []int{status}, "response": body})

	case "expired":
		oldTS := time.Now().UTC().Add(-10 * time.Minute).Unix()
		sig, ts := h.sign(oldTS, validBody)
		status, body := h.sendWebhook(validBody, sig, ts)
		c.JSON(http.StatusOK, gin.H{"mode": req.Mode, "webhook_id": webhookID, "statuses": []int{status}, "response": body})

	case "duplicate":
		sig, ts := h.sign(nowTS, validBody)
		statuses := make([]int, 5)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				st, _ := h.sendWebhook(validBody, sig, ts)
				statuses[idx] = st
			}(i)
		}
		close(start)
		wg.Wait()
		c.JSON(http.StatusOK, gin.H{"mode": req.Mode, "webhook_id": webhookID, "statuses": statuses})
	}
}

func (h *Handler) sign(ts int64, rawBody []byte) (string, string) {
	tsStr := strconv.FormatInt(ts, 10)
	mac := hmac.New(sha256.New, []byte(h.webhookSecret))
	mac.Write([]byte(tsStr))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	return hex.EncodeToString(mac.Sum(nil)), tsStr
}

func (h *Handler) sendWebhook(rawBody []byte, sig, ts string) (int, string) {
	req, err := http.NewRequest(http.MethodPost, h.apiBaseURL+"/webhooks/payment", bytes.NewReader(rawBody))
	if err != nil {
		return 0, err.Error()
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", sig)
	req.Header.Set("X-Timestamp", ts)

	resp, err := h.client.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}
