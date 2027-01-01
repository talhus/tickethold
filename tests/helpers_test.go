package tests

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

const (
	defaultAPIBaseURL = "http://localhost:8085"
	seededEventID     = "11111111-1111-1111-1111-111111111111"
)

func apiBaseURL() string {
	if v := os.Getenv("API_BASE_URL"); v != "" {
		return v
	}
	return defaultAPIBaseURL
}

func openTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	_ = godotenv.Load("../.env")
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Fatal("DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect test db: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("ping test db: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// resetSeededEvent clears test rows and resets the seeded event back to `seats` available seats.
func resetSeededEvent(t *testing.T, pool *pgxpool.Pool, seats int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := pool.Exec(ctx, `DELETE FROM outbox_events`); err != nil {
		t.Fatalf("clear outbox_events: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM processed_webhooks`); err != nil {
		t.Fatalf("clear processed_webhooks: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM reservations WHERE event_id = $1`, seededEventID); err != nil {
		t.Fatalf("clear reservations: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE events SET available_seats = $1 WHERE id = $2`, seats, seededEventID); err != nil {
		t.Fatalf("reset event seats: %v", err)
	}
}

func postReservation(t *testing.T, client *http.Client, userID, email, idemKey string, seats int) (int, []byte) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"event_id":   seededEventID,
		"user_email": email,
		"seats":      seats,
	})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}

	req, err := http.NewRequest(http.MethodPost, apiBaseURL()+"/reservations", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-User-ID", userID)
	req.Header.Set("Idempotency-Key", idemKey)

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST /reservations failed: %v", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp.StatusCode, body
}

func getReservation(t *testing.T, client *http.Client, userID, reservationID string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, apiBaseURL()+"/reservations/"+reservationID, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("X-User-ID", userID)

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET /reservations/%s failed: %v", reservationID, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp.StatusCode, body
}

func testWebhookSecret(t *testing.T) string {
	t.Helper()
	_ = godotenv.Load("../.env")
	secret := os.Getenv("WEBHOOK_SECRET")
	if secret == "" {
		t.Fatal("WEBHOOK_SECRET is not set")
	}
	return secret
}

func signWebhook(secret string, ts int64, rawBody []byte) (string, string) {
	tsStr := strconv.FormatInt(ts, 10)
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(tsStr))
	h.Write([]byte("."))
	h.Write(rawBody)
	return hex.EncodeToString(h.Sum(nil)), tsStr
}

func postWebhook(client *http.Client, rawBody []byte, signature, timestamp string) (int, []byte, error) {
	req, err := http.NewRequest(http.MethodPost, apiBaseURL()+"/webhooks/payment", bytes.NewReader(rawBody))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", signature)
	req.Header.Set("X-Timestamp", timestamp)

	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, body, nil
}
