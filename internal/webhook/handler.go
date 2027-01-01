package webhook

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

// Handler exposes the payment webhook HTTP endpoint.
type Handler struct {
	service *Service
}

// NewHandler constructs a webhook Handler.
func NewHandler(service *Service) *Handler {
	return &Handler{service: service}
}

// RegisterRoutes attaches webhook routes to the given router group.
func (h *Handler) RegisterRoutes(rg *gin.RouterGroup) {
	rg.POST("/webhooks/payment", h.HandlePaymentWebhook)
}

// HandlePaymentWebhook handles POST /webhooks/payment.
func (h *Handler) HandlePaymentWebhook(c *gin.Context) {
	rawBody, err := io.ReadAll(io.LimitReader(c.Request.Body, 1<<20))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read request body"})
		return
	}

	sig := c.GetHeader("X-Signature")
	ts := c.GetHeader("X-Timestamp")

	if err := h.service.VerifySignature(rawBody, sig, ts, time.Now().UTC()); err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid webhook signature or timestamp"})
		return
	}

	var payload PaymentWebhookPayload
	if err := json.Unmarshal(rawBody, &payload); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid json payload"})
		return
	}

	if err := h.service.ProcessPayment(c.Request.Context(), payload); err != nil {
		switch {
		case errors.Is(err, ErrReservationNotFound):
			c.JSON(http.StatusConflict, gin.H{"error": "reservation not found or not held"})
		default:
			log.Printf("process payment webhook failed: %v", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
		}
		return
	}

	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}
