package config

import (
	"fmt"
	"os"
)

// Config holds runtime configuration loaded from environment variables.
type Config struct {
	Port          string
	DatabaseURL   string
	RedisAddr     string
	RabbitMQURL   string
	WebhookSecret string
	EncryptionKey string
	InstanceID    string
}

// Load reads required and optional environment variables into a Config struct.
func Load() (*Config, error) {
	cfg := &Config{
		Port:          getEnv("PORT", "8085"),
		DatabaseURL:   os.Getenv("DATABASE_URL"),
		RedisAddr:     getEnv("REDIS_ADDR", "localhost:6381"),
		RabbitMQURL:   os.Getenv("RABBITMQ_URL"),
		WebhookSecret: os.Getenv("WEBHOOK_SECRET"),
		EncryptionKey: os.Getenv("ENCRYPTION_KEY"),
		InstanceID:    getEnv("INSTANCE_ID", "api-1"),
	}

	if cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL is required")
	}
	if cfg.RabbitMQURL == "" {
		return nil, fmt.Errorf("RABBITMQ_URL is required")
	}
	if cfg.WebhookSecret == "" {
		return nil, fmt.Errorf("WEBHOOK_SECRET is required")
	}
	if cfg.EncryptionKey == "" {
		return nil, fmt.Errorf("ENCRYPTION_KEY is required")
	}

	return cfg, nil
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
