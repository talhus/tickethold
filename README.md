# TicketHold

TicketHold is a small Go backend learning project built as a modular monolith to practice concurrency control, transactional outbox delivery, webhook verification, idempotency, ownership checks, rate limiting, and multi-instance Server-Sent Events (SSE).

It is not a production ticketing platform; it focuses on core backend failure modes around a single seeded event (`available_seats = 5`).

## Architecture

```mermaid
flowchart LR
    Client["Client / Live Demo UI"] -->|HTTP / SSE| API1["Go API (api-1 :8085)"]
    Client2["SSE Client 2"] -->|SSE| API2["Go API (api-2 :8086)"]
    API1 --> PG[("PostgreSQL 16")]
    API1 --> Redis[("Redis 7")]
    API2 --> PG
    API2 --> Redis
    API1 -->|"OutboxRelay (SKIP LOCKED)"| RMQ["RabbitMQ 3"]
    API1 -.->|"Pub/Sub: event:<id>:seats"| Redis
    Redis -.->|"Pub/Sub fan-out"| API2
```

## What Is Implemented

- **Atomic seat holds (`POST /reservations`):** Uses `SELECT ... FOR UPDATE` on `events` inside a PostgreSQL transaction so concurrent holds serialize on the same event row and never oversell. Handles `Idempotency-Key` both before the transaction and on unique-constraint (`23505`) races, verifying ownership before replaying.
- **State machine:** `HELD -> PAID` and `HELD -> EXPIRED` enforced via conditional `UPDATE ... WHERE status = 'HELD'`.
- **Ownership / anti-enumeration (`GET /reservations/:id`):** Queries with `WHERE id = $1 AND user_id = $2`, returning `404 Not Found` for both missing records and records owned by another user.
- **Hashing vs. encryption (`internal/security`):** One-way `SHA-256` helper (`HashAPIKey`) and two-way `AES-256-GCM` ticket code encryption/decryption (`TicketCipher` with a fresh random `crypto/rand` nonce per call). Ciphertext stays hidden from JSON (`json:"-"`); plaintext `ticket_code` is returned only to the owner on `GET /reservations/:id`.
- **Webhook verification & atomic outbox (`POST /webhooks/payment`):** Reads the raw request body, validates a `±5 minute` Unix timestamp window, verifies `HMAC-SHA256` over `<timestamp>.<rawBody>` with `hmac.Equal`, then atomically inserts into `processed_webhooks` (`ON CONFLICT DO NOTHING`), transitions `HELD -> PAID`, and inserts a `PENDING` row into `outbox_events` in one database transaction.
- **Outbox relay worker (`internal/worker/outbox_relay.go`):** Polls `PENDING` rows with `FOR UPDATE SKIP LOCKED`, manages AMQP connection/channel recovery, declares the durable `ticket.paid` queue on connect, publishes persistent messages with `MessageId = outbox.ID`, and updates either `PUBLISHED` + `published_at` or `retry_count + 1`.
- **Expiry worker (`internal/worker/expiry_worker.go`):** Periodically selects distinct events with overdue `HELD` reservations, locks rows in a consistent order (`events` ordered by `id`, then `reservations`), marks still-`HELD` rows `EXPIRED` in a batch (`ANY($2)`), and refunds aggregated seat counts per event.
- **Atomic rate limiting (`internal/middleware/rate_limit.go`):** Redis Lua script (`INCR` + conditional `EXPIRE` + `TTL`) applied to `POST /reservations` after auth (`10` requests per `10s` per user, falling back to client IP). Returns `429 Too Many Requests` with `Retry-After` and fails open if Redis errors.
- **Multi-instance SSE (`GET /events/:id/stream`):** Publishes post-commit seat updates to Redis Pub/Sub (`event:<id>:seats`). `SubscribeSeatUpdates` uses non-blocking sends and cancels cleanly on client disconnect; the handler flushes headers, sends 15s keep-alive comments, and exposes `X-Instance-ID`.
- **Live Demo Console (`web/` + `internal/demo`):** Static vanilla HTML/CSS/JS console served at `/` that calls the real API endpoints and provides server-side webhook signing (`POST /demo/webhooks/simulate`) so `WEBHOOK_SECRET` never reaches the browser.

## Known Simplifications & Limitations

- **Dev auth only:** `internal/middleware/auth.go` reads `X-User-ID` directly for local testing. There is no JWT/session layer yet.
- **Stub CLI:** `cmd/mock-payer/main.go` is still a stub; interactive webhook simulation is handled by `internal/demo/handler.go`.
- **No downstream consumer:** Messages are published to RabbitMQ queue `ticket.paid`, but no email/SMS consumer is implemented in this repository.
- **Outbox & crypto follow-ups:** Key rotation, AAD binding for `AES-256-GCM`, dead-letter handling when `retry_count` grows, batching broker outage retries, and re-checking `idempotency_key` after `FOR UPDATE` on the last remaining seat are not implemented yet.
- **Single-instance startup check:** `cmd/api/main.go` exits on startup if Postgres, Redis, or RabbitMQ is unreachable. Once running, losing RabbitMQ does not stop `POST /webhooks/payment`, and losing Redis fails open for rate limiting while pausing live SSE updates.
- **Demo endpoints:** `/demo/*` endpoints (`state`, `reset`, `webhooks/simulate`) are meant strictly for local demos.

## Project Layout

```text
cmd/
  api/              HTTP server (:8085), worker wiring, static demo console
  mock-payer/       Stub CLI for webhook testing
internal/
  broker/           RabbitMQ connection helper
  cache/            Redis client helper
  config/           Env config loader
  db/               PostgreSQL pgxpool helper
  demo/             Local demo state, reset, and webhook simulation handlers
  domain/           Structs and status constants
  middleware/       X-User-ID auth stub and Redis Lua rate limiter
  reservation/      Create, GetByID, Redis Pub/Sub subscribe, SSE handler
  security/         SHA-256 hashing and AES-256-GCM TicketCipher
  webhook/          HMAC verification and single-transaction outbox processing
  worker/           OutboxRelay and ExpiryWorker
migrations/
  001_init.sql      Schema, indexes, and 1 seeded event (5 seats)
tests/
  chaos_test.go     6 integration/chaos tests
  helpers_test.go   HTTP, DB reset, and webhook signing helpers
web/
  index.html        Demo console markup
  styles.css        Console styles
  app.js            SSE and fetch handlers
```

## Quick Start

1. Copy environment defaults (already present locally if you cloned with `.env`, otherwise copy):
   ```bash
   cp .env.example .env
   ```
2. Start PostgreSQL (`5434`), Redis (`6381`), and RabbitMQ (`5674` / UI `15674`):
   ```bash
   docker compose up -d
   ```
3. Run the API:
   ```bash
   go run ./cmd/api
   ```
4. Open the Live Demo Console at `http://localhost:8085`.

Seeded event ID: `11111111-1111-1111-1111-111111111111` (`available_seats = 5`, `price_cents = 4900`).

To see cross-instance SSE updates via Redis Pub/Sub, run a second instance in another terminal:
```bash
PORT=8086 INSTANCE_ID=api-2 go run ./cmd/api
```
Open both `http://localhost:8085` and `http://localhost:8086` side by side.

## Endpoints

| Method & Path | Auth | Purpose |
| --- | --- | --- |
| `GET /health` | None | Health check returning `status` and `instance_id` |
| `POST /reservations` | `X-User-ID` + `Idempotency-Key` + RateLimit | Atomically hold seats and store encrypted ticket code |
| `GET /reservations/:id` | `X-User-ID` | Fetch owned reservation with decrypted `ticket_code` (`404` otherwise) |
| `GET /events/:id/stream` | None | SSE stream of live `available_seats` updates |
| `POST /webhooks/payment` | HMAC (`X-Signature`, `X-Timestamp`) | Verify webhook, dedupe, mark `PAID`, insert `outbox_events` |
| `GET /demo/state` | None (local demo) | Dashboard counts and recent reservations |
| `POST /demo/reset` | None (local demo) | Clear demo rows, reset event to 5 seats, publish to Redis |
| `POST /demo/webhooks/simulate` | None (local demo) | Sign and send `valid`, `tampered`, `expired`, or 5x `duplicate` webhooks |

## Running Tests

Start Docker Compose and the API (`go run ./cmd/api`), then run:

```bash
go test -race -count=1 -v ./...
```

Included tests:
- **`internal/security` (5 unit tests):** `TestHashAPIKey`, `TestNewTicketCipher_InvalidKeyLength`, `TestEncryptDecryptRoundTrip`, `TestEncrypt_SamePlaintextDifferentCiphertext`, `TestDecrypt_TamperedAndTruncatedCiphertext`.
- **`tests/chaos_test.go` (6 integration/chaos tests):** `TestOverselling100Goroutines`, `TestTamperedAndExpiredWebhook`, `TestConcurrentDuplicateWebhooks`, `TestRabbitMQOutageRecovery` (stops and restarts the `tickethold-rabbitmq` container), `TestExpirySeatRefund` (includes `double_refund`), `TestIDOR_CannotReadOtherUsersReservation`.

All 11 tests passed with `go test -race -count=1 -v ./...` prior to commit (note: `TestRabbitMQOutageRecovery` requires Docker access to stop/start `tickethold-rabbitmq`).
