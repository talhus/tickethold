package middleware

import (
	"context"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

var rateLimitScript = redis.NewScript(`
		local count = redis.call('INCR',KEYS[1])
		if count == 1 then 
			redis.call('EXPIRE', KEYS[1], ARGV[1])
		end
		local ttl = redis.call('TTL', KEYS[1])
		return {count,ttl}
		`)

// RateLimit enforces a per-caller request quota using Redis.
func RateLimit(redisClient *redis.Client, limit int, window time.Duration) gin.HandlerFunc {
	return func(c *gin.Context) {
		if redisClient == nil {
			c.Next()
			return
		}

		//key selector
		userID := c.GetString(UserIDContextKey)
		key := "rl:ip:" + c.ClientIP()
		if userID != "" {
			key = "rl:user:" + userID
		}
		//execute script
		ctx, cancel := context.WithTimeout(c.Request.Context(), 1*time.Second)
		defer cancel()
		//args
		windowSeconds := int(window.Seconds())
		if windowSeconds <= 0 {
			windowSeconds = 1
		}
		res, err := rateLimitScript.Run(ctx, redisClient, []string{key}, windowSeconds).Slice()
		if err != nil || len(res) != 2 {
			log.Printf("rate limit error: %v", err)
			c.Next()
			return
		}
		count, ok1 := res[0].(int64)
		ttl, ok2 := res[1].(int64)
		if !ok1 || !ok2 {
			c.Next()
			return
		}
		if count > int64(limit) {
			if ttl > 0 {
				c.Header("Retry-After", strconv.FormatInt(ttl, 10))
			}
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"error": "rate limit exceeded",
			})
			return
		}

		c.Next()
	}
}
