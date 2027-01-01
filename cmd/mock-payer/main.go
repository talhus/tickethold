package main

import (
	"log"
)

func main() {
	// TODO: Build a small CLI tool to simulate an external payment provider sending
	// webhooks to POST /webhooks/payment.
	//
	// Suggested flags:
	//   -url            target webhook URL (default: http://localhost:8085/webhooks/payment)
	//   -secret         HMAC shared secret (read from WEBHOOK_SECRET env var if unset)
	//   -reservation-id UUID of the reservation to mark PAID
	//   -webhook-id     unique webhook ID (reuse to test idempotency)
	//   -amount-cents   payment amount in cents
	//   -mode           one of: valid | tampered | expired | duplicate
	//
	// TODO:
	// 1. Build the JSON payload bytes.
	// 2. Compute timestamp header (use an old timestamp in "expired" mode).
	// 3. Sign "<timestamp>.<rawBody>" with HMAC-SHA256 using the shared secret
	//    (modify the body or signature after signing in "tampered" mode).
	// 4. Send the HTTP request(s) (send multiple concurrent requests with the same
	//    webhook_id in "duplicate" mode) and print status codes & response bodies.
	log.Println("TODO: implement mock-payer CLI")
}
