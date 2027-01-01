package reservation

import (
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"tickethold/internal/middleware"
)

type createReservationRequest struct {
	EventID   uuid.UUID `json:"event_id" binding:"required"`
	UserEmail string    `json:"user_email" binding:"required,email"`
	Seats     int       `json:"seats" binding:"required,gt=0"`
}

// Handler exposes HTTP endpoints for reservations and live seat streams.
type Handler struct {
	service *Service
}

// NewHandler constructs a reservation Handler.
func NewHandler(service *Service) *Handler {
	return &Handler{service: service}
}

// RegisterRoutes attaches reservation routes to the given router group.
func (h *Handler) RegisterRoutes(rg *gin.RouterGroup, authMiddleware, rateLimitMiddleware gin.HandlerFunc) {
	rg.POST("/reservations", authMiddleware, rateLimitMiddleware, h.CreateReservation)
	rg.GET("/reservations/:id", authMiddleware, h.GetReservation)
	rg.GET("/events/:id/stream", h.StreamEventSeats)
}

// CreateReservation handles POST /reservations.
func (h *Handler) CreateReservation(c *gin.Context) {
	userID := strings.TrimSpace(c.GetString(middleware.UserIDContextKey))
	if userID == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}

	idempotencyKey := strings.TrimSpace(c.GetHeader("Idempotency-Key"))
	if idempotencyKey == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Idempotency-Key header is required"})
		return
	}

	var req createReservationRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}

	res, err := h.service.Create(c.Request.Context(), CreateReservationInput{
		EventID:        req.EventID,
		UserID:         userID,
		UserEmail:      strings.TrimSpace(req.UserEmail),
		Seats:          req.Seats,
		IdempotencyKey: idempotencyKey,
	})
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidInput):
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		case errors.Is(err, ErrEventNotFound), errors.Is(err, ErrReservationNotFound):
			c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		case errors.Is(err, ErrInsufficientSeats):
			c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		case errors.Is(err, ErrServicesUnavailable):
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
		default:
			log.Printf("create reservation failed: %v", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
		}
		return
	}

	c.JSON(http.StatusCreated, res)
}

// GetReservation handles GET /reservations/:id.
func (h *Handler) GetReservation(c *gin.Context) {
	userID := strings.TrimSpace(c.GetString(middleware.UserIDContextKey))
	if userID == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}

	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid reservation id"})
		return
	}

	res, err := h.service.GetByID(c.Request.Context(), id, userID)
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidInput):
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		case errors.Is(err, ErrReservationNotFound):
			c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		case errors.Is(err, ErrServicesUnavailable):
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
		default:
			log.Printf("get reservation failed: %v", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
		}
		return
	}
	c.JSON(http.StatusOK, res)
}

// StreamEventSeats handles GET /events/:id/stream (Server-Sent Events).
func (h *Handler) StreamEventSeats(c *gin.Context) {
	// 1. Parse and validate the event UUID before opening a long-lived stream.
	eventID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid event id"})
		return
	}

	// 2. Ensure the underlying response writer supports flushing chunks immediately.
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "streaming not supported"})
		return
	}

	// 3. Subscribe to Redis Pub/Sub for this event's live seat updates.
	ctx := c.Request.Context()
	updates, err := h.service.SubscribeSeatUpdates(ctx, eventID)
	if err != nil {
		if errors.Is(err, ErrServicesUnavailable) {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
			return
		}
		log.Printf("subscribe seat updates failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
		return
	}

	// 4. Set SSE headers so browsers and proxies treat this as an open event stream.
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Header("X-Accel-Buffering", "no")
	c.Header("X-Instance-ID", h.service.instanceID)

	// Flush headers immediately so the client knows the stream is connected.
	flusher.Flush()

	// 5. Send periodic keep-alive comments so proxies don't drop idle connections.
	keepAlive := time.NewTicker(15 * time.Second)
	defer keepAlive.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case payload, ok := <-updates:
			if !ok {
				return
			}
			c.SSEvent("seats", payload)
			flusher.Flush()
		case <-keepAlive.C:
			_, _ = c.Writer.Write([]byte(": keep-alive\n\n"))
			flusher.Flush()
		}
	}
}
