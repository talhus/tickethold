package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/joho/godotenv"

	"tickethold/internal/broker"
	"tickethold/internal/cache"
	"tickethold/internal/config"
	"tickethold/internal/db"
	"tickethold/internal/demo"
	"tickethold/internal/middleware"
	"tickethold/internal/reservation"
	"tickethold/internal/security"
	"tickethold/internal/webhook"
	"tickethold/internal/worker"
)

func main() {
	if err := godotenv.Load(); err != nil {
		log.Printf("no .env file loaded: %v (using environment variables)", err)
	}

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pg, err := db.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("connect postgres: %v", err)
	}
	defer pg.Close()

	rdb, err := cache.Connect(ctx, cfg.RedisAddr)
	if err != nil {
		log.Fatalf("connect redis: %v", err)
	}
	defer func() {
		if err := rdb.Close(); err != nil {
			log.Printf("close redis: %v", err)
		}
	}()

	rmq, err := broker.Connect(cfg.RabbitMQURL)
	if err != nil {
		log.Fatalf("connect rabbitmq: %v", err)
	}
	defer func() {
		if err := rmq.Close(); err != nil {
			log.Printf("close rabbitmq: %v", err)
		}
	}()

	ticketCipher, err := security.NewTicketCipher([]byte(cfg.EncryptionKey))
	if err != nil {
		log.Fatalf("init ticket cipher: %v", err)
	}

	resService := reservation.NewService(pg.Pool, rdb.Client, cfg.InstanceID, ticketCipher)
	resHandler := reservation.NewHandler(resService)

	whService := webhook.NewService(pg.Pool, rdb.Client, cfg.WebhookSecret)
	whHandler := webhook.NewHandler(whService)

	router := gin.Default()
	router.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok", "instance_id": cfg.InstanceID})
	})

	api := router.Group("")
	rateLimiter := middleware.RateLimit(rdb.Client, 10, 10*time.Second)
	resHandler.RegisterRoutes(api, middleware.Auth(), rateLimiter)
	whHandler.RegisterRoutes(api)

	demoHandler := demo.NewHandler(pg.Pool, rdb.Client, cfg.WebhookSecret, cfg.Port, cfg.InstanceID)
	demoActionLimiter := middleware.RateLimit(rdb.Client, 10, time.Minute)
	demoHandler.RegisterRoutes(router.Group("/demo"), demoActionLimiter)

	router.Static("/static", "./web")
	router.GET("/", func(c *gin.Context) {
		c.File("./web/index.html")
	})

	outboxRelay := worker.NewOutboxRelay(pg.Pool, cfg.RabbitMQURL, 2*time.Second, 50)
	expiryWorker := worker.NewExpiryWorker(pg.Pool, rdb.Client, 5*time.Second, 50)

	go outboxRelay.Start(ctx)
	go expiryWorker.Start(ctx)

	srv := &http.Server{
		Addr:    ":" + cfg.Port,
		Handler: router,
	}

	go func() {
		log.Printf("TicketHold API [%s] listening on :%s", cfg.InstanceID, cfg.Port)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down gracefully...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown error: %v", err)
	}
	log.Println("server exited")
}
