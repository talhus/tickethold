package tests

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// NOTE: Run all chaos tests with race detection enabled:
//   go test -race -v ./tests/...
//   go test -race ./...

func TestOverselling100Goroutines(t *testing.T) {
	var created, conflict, other atomic.Int64
	pool := openTestPool(t)
	resetSeededEvent(t, pool, 5)
	client := &http.Client{Timeout: 10 * time.Second}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			st, _ := postReservation(t, client, fmt.Sprintf("user-%d", idx), fmt.Sprintf("email-%d@example.com", idx), fmt.Sprintf("idem-%d", idx), 1)
			switch st {
			case http.StatusCreated:
				created.Add(1)
			case http.StatusConflict:
				conflict.Add(1)
			default:
				other.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	//
	if created.Load() != 5 {
		t.Errorf("expected 5 created reservations, got %d", created.Load())
	}
	if conflict.Load() != 95 {
		t.Errorf("expected 95 conflict reservations, got %d", conflict.Load())
	}
	if other.Load() != 0 {
		t.Errorf("expected 0 other reservations, got %d", other.Load())
	}
	query := `SELECT available_seats FROM events WHERE id = $1`
	var availableSeats int64
	err := pool.QueryRow(t.Context(), query, seededEventID).Scan(&availableSeats)
	if err != nil {
		t.Fatalf("failed to query available seats: %v", err)
	}

	if availableSeats != 0 {
		t.Errorf("expected 0 available seats, got %d", availableSeats)
	}

	//reservations
	query = `SELECT COUNT(*) FROM reservations WHERE event_id = $1`
	var reservationCount int64
	err = pool.QueryRow(t.Context(), query, seededEventID).Scan(&reservationCount)
	if err != nil {
		t.Fatalf("failed to query reservation count: %v", err)
	}

	if reservationCount != 5 {
		t.Errorf("expected 5 reservations, got %d", reservationCount)
	}

}

func TestTamperedAndExpiredWebhook(t *testing.T) {
	pool := openTestPool(t)
	resetSeededEvent(t, pool, 5)
	client := &http.Client{Timeout: 5 * time.Second}
	secret := testWebhookSecret(t)

	status, msg := postReservation(t, client, "user-a", "user-a@email.com", "idem-tampered", 1)
	if status != http.StatusCreated {
		t.Fatalf("expected 201 from POST /reservations, got %d: %s", status, msg)
	}

	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(msg, &created); err != nil {
		t.Fatalf("json unmarshal error: %v", err)
	}

	validBody, err := json.Marshal(map[string]any{
		"webhook_id":     "wh-tampered-1",
		"reservation_id": created.ID,
		"amount_cents":   4900,
		"status":         "succeeded",
	})
	if err != nil {
		t.Fatalf("marshal valid webhook body: %v", err)
	}

	tamperedBody, err := json.Marshal(map[string]any{
		"webhook_id":     "wh-tampered-1",
		"reservation_id": created.ID,
		"amount_cents":   1,
		"status":         "succeeded",
	})
	if err != nil {
		t.Fatalf("marshal tampered webhook body: %v", err)
	}

	// 1. Valid signature over validBody, but send tamperedBody -> must return 401.
	sig, ts := signWebhook(secret, time.Now().UTC().Unix(), validBody)
	st, body, err := postWebhook(client, tamperedBody, sig, ts)
	if err != nil {
		t.Fatalf("tampered webhook request failed: %v", err)
	}
	if st != http.StatusUnauthorized {
		t.Errorf("tampered webhook: expected 401, got %d: %s", st, body)
	}

	// 2. Valid signature, but timestamp is 10 minutes old -> must return 401.
	oldTS := time.Now().UTC().Add(-10 * time.Minute).Unix()
	expiredSig, expiredTS := signWebhook(secret, oldTS, validBody)
	st, body, err = postWebhook(client, validBody, expiredSig, expiredTS)
	if err != nil {
		t.Fatalf("expired webhook request failed: %v", err)
	}
	if st != http.StatusUnauthorized {
		t.Errorf("expired webhook: expected 401, got %d: %s", st, body)
	}

	// 3. Assert database state was untouched.
	var resStatus string
	if err := pool.QueryRow(t.Context(), `SELECT status FROM reservations WHERE id = $1`, created.ID).Scan(&resStatus); err != nil {
		t.Fatalf("query reservation status: %v", err)
	}
	if resStatus != "HELD" {
		t.Errorf("expected reservation status HELD, got %s", resStatus)
	}

	var processedCount, outboxCount int
	if err := pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM processed_webhooks`).Scan(&processedCount); err != nil {
		t.Fatalf("query processed_webhooks count: %v", err)
	}
	if processedCount != 0 {
		t.Errorf("expected 0 processed_webhooks rows, got %d", processedCount)
	}
	if err := pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM outbox_events`).Scan(&outboxCount); err != nil {
		t.Fatalf("query outbox_events count: %v", err)
	}
	if outboxCount != 0 {
		t.Errorf("expected 0 outbox_events rows, got %d", outboxCount)
	}
}

func TestConcurrentDuplicateWebhooks(t *testing.T) {
	// TODO: Create a HELD reservation, then fire 5 identical validly signed webhooks
	pool := openTestPool(t)
	resetSeededEvent(t, pool, 5)
	client := &http.Client{Timeout: 5 * time.Second}
	secret := testWebhookSecret(t)

	status, msg := postReservation(t, client, "user-a", "user-a@email.com", "idem-tampered", 1)
	var created struct {
		ID string `json:"id"`
	}
	if status != 201 {
		t.Errorf("Expected status %v, got %v", 201, status)
	}
	if err := json.Unmarshal(msg, &created); err != nil {
		t.Fatalf("json unmashal error %v", err)
	}
	validBody, err := json.Marshal(map[string]any{
		"webhook_id":     "wh-tampered-1",
		"reservation_id": created.ID,
		"amount_cents":   4900,
		"status":         "succeeded",
	})
	if err != nil {
		t.Fatalf("marshal valid webhook body: %v", err)
	}
	sig, ts := signWebhook(secret, time.Now().UTC().Unix(), validBody)
	type result struct {
		status int
		body   []byte
		err    error
	}
	results := make(chan result, 5)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			st, body, err := postWebhook(client, validBody, sig, ts)
			results <- result{st, body, err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	for r := range results {
		if r.err != nil {
			t.Errorf("duplicate webhook request failed: %v", r.err)
			continue
		}
		if r.status != http.StatusOK {
			t.Errorf("expected 200, got %d: %s", r.status, r.body)
		}
	}

	var processedCount, outboxCount int
	if err := pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM processed_webhooks WHERE webhook_id = $1`, "wh-tampered-1").Scan(&processedCount); err != nil {
		t.Fatalf("query processed_webhooks count: %v", err)
	}
	if processedCount != 1 {
		t.Errorf("expected 1 processed_webhooks row, got %d", processedCount)
	}

	var resStatus string
	if err := pool.QueryRow(t.Context(), `SELECT status FROM reservations WHERE id = $1`, created.ID).Scan(&resStatus); err != nil {
		t.Fatalf("query reservation status: %v", err)
	}
	if resStatus != "PAID" {
		t.Errorf("expected reservation status PAID, got %s", resStatus)
	}

	if err := pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM outbox_events`).Scan(&outboxCount); err != nil {
		t.Fatalf("query outbox_events count: %v", err)
	}
	if outboxCount != 1 {
		t.Errorf("expected 1 outbox_events row, got %d", outboxCount)
	}
}

func TestRabbitMQOutageRecovery(t *testing.T) {
	// 1. Stop RabbitMQ (always restart it in cleanup so the container is never left down).
	t.Cleanup(func() {
		_ = exec.Command("docker", "start", "tickethold-rabbitmq").Run()
	})
	if err := exec.Command("docker", "stop", "tickethold-rabbitmq").Run(); err != nil {
		t.Fatalf("failed to stop rabbitmq: %v", err)
	}

	pool := openTestPool(t)
	resetSeededEvent(t, pool, 5)
	client := &http.Client{Timeout: 5 * time.Second}

	var created struct {
		ID string `json:"id"`
	}
	resStatus, body := postReservation(t, client, "user-a", "user-a@email.com", "idem-outage-1", 3)
	if resStatus != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", resStatus, body)
	}
	if err := json.Unmarshal(body, &created); err != nil {
		t.Fatalf("failed to unmarshal reservation: %v", err)
	}

	// 2. Complete a valid payment webhook while RabbitMQ is unreachable -> must still return 200.
	secret := testWebhookSecret(t)
	validBody, err := json.Marshal(map[string]any{
		"webhook_id":     "wh-outage-1",
		"reservation_id": created.ID,
		"amount_cents":   4900,
		"status":         "succeeded",
	})
	if err != nil {
		t.Fatalf("json marshal error: %v", err)
	}
	sig, ts := signWebhook(secret, time.Now().UTC().Unix(), validBody)

	st, respBody, err := postWebhook(client, validBody, sig, ts)
	if err != nil {
		t.Fatalf("webhook request error: %v", err)
	}
	if st != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", st, respBody)
	}

	// 3. Verify DB committed PAID + PENDING outbox row and retry_count increments while broker is down.
	var resStatusDB string
	if err := pool.QueryRow(t.Context(), `SELECT status FROM reservations WHERE id = $1`, created.ID).Scan(&resStatusDB); err != nil {
		t.Fatalf("query reservation status: %v", err)
	}
	if resStatusDB != "PAID" {
		t.Fatalf("expected reservation status PAID, got %s", resStatusDB)
	}

	time.Sleep(5 * time.Second)

	var outboxStatus string
	var retryCount int
	if err := pool.QueryRow(t.Context(), `SELECT status, retry_count FROM outbox_events LIMIT 1`).Scan(&outboxStatus, &retryCount); err != nil {
		t.Fatalf("query outbox_events during outage: %v", err)
	}
	if outboxStatus != "PENDING" {
		t.Errorf("expected outbox status PENDING during outage, got %s", outboxStatus)
	}
	if retryCount <= 0 {
		t.Errorf("expected retry_count > 0 during outage, got %d", retryCount)
	}

	// 4. Bring RabbitMQ back up.
	if err := exec.Command("docker", "start", "tickethold-rabbitmq").Run(); err != nil {
		t.Fatalf("failed to start rabbitmq: %v", err)
	}

	// 5. Wait until OutboxRelay reconnects and flips the row to PUBLISHED with published_at set.
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.Now().Add(25 * time.Second)

	for range ticker.C {
		var publishedAt *time.Time
		if err := pool.QueryRow(t.Context(), `SELECT status, published_at FROM outbox_events LIMIT 1`).Scan(&outboxStatus, &publishedAt); err != nil {
			t.Fatalf("query outbox_events after recovery: %v", err)
		}
		if outboxStatus == "PUBLISHED" && publishedAt != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for outbox PUBLISHED (last status=%s, published_at=%v)", outboxStatus, publishedAt)
		}
	}
}

func TestExpirySeatRefund(t *testing.T) {
	var (
		status         string
		availableSeats int
	)

	// TODO:
	// 1. Create a HELD reservation for N seats.
	pool := openTestPool(t)
	resetSeededEvent(t, pool, 5)
	client := &http.Client{}
	resStatus, body := postReservation(t, client, "user-exp", "exp@example.com", "idem-exp-1", 3)
	if resStatus != 201 {
		t.Errorf("Expected status code 201, got %v", resStatus)
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(body), &created); err != nil {
		t.Fatalf("failed to unmarshal reservation: %v", err)
	}
	if _, err := pool.Exec(t.Context(), `UPDATE reservations SET expires_at = NOW() - INTERVAL '1 minute' WHERE id = $1`, created.ID); err != nil {
		t.Fatalf("failed to update reservation expires_at: %v", err)
	}
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.Now().Add(10 * time.Second)
	for range ticker.C {
		query := `SELECT status FROM reservations WHERE id = $1`
		err := pool.QueryRow(t.Context(), query, created.ID).Scan(&status)
		if err != nil {
			t.Fatalf("failed to query event: %v", err)
		}
		if status == "EXPIRED" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("failed to query event(deadline): %v", err)
		}
	}
	//second
	query := `SELECT available_seats FROM events WHERE id = $1`
	if err := pool.QueryRow(t.Context(), query, seededEventID).Scan(&availableSeats); err != nil {
		t.Fatalf("failed to query event: %v", err)
	}

	if availableSeats != 5 {
		t.Errorf("Expected available seats 5, got %v", availableSeats)
	}

	t.Run("double refund", func(t *testing.T) {
		time.Sleep(6 * time.Second)
		err := pool.QueryRow(t.Context(), `SELECT available_seats FROM events WHERE id = $1`, seededEventID).Scan(&availableSeats)
		if err != nil {
			t.Fatalf("failed to query event: %v", err)
		}
		if availableSeats != 5 {
			t.Errorf("Expected available seats 5, got %v", availableSeats)
		}
	})
}

func TestIDOR_CannotReadOtherUsersReservation(t *testing.T) {
	// TODO:
	// 1. Create a HELD reservation as user A (e.g. X-User-ID: user-a).
	pool := openTestPool(t)
	resetSeededEvent(t, pool, 5)
	client := &http.Client{}
	stCode, reservation := postReservation(t, client, "user-a", "email-a@example.com", "idem-a", 1)
	if stCode != 201 {
		t.Errorf("Expected status code 201, got %v", stCode)
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(reservation), &created); err != nil {
		t.Fatalf("failed to unmarshal reservation: %v", err)
	}
	stCode2, reservation2 := getReservation(t, client, "user-b", created.ID)
	if stCode2 != 404 {
		t.Errorf("Expected status code 404, got %v", stCode2)
	}
	if strings.Contains(string(reservation2), "ticket_code") {
		t.Errorf("Expected reservation2 not contain ticket_code")
	}
	stCode3, reservation3 := getReservation(t, client, "user-a", created.ID)
	if stCode3 != 200 {
		t.Errorf("Expected status code 200, got %v", stCode3)
	}
	if !strings.Contains(string(reservation3), "ticket_code") {
		t.Errorf("Expected reservation3 contain ticket_code")
	}
}
