package middleware

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

// UserIDContextKey is the Gin context key holding the authenticated caller's user ID.
const UserIDContextKey = "auth_user_id"

// Auth extracts the caller identity into the Gin context.
func Auth() gin.HandlerFunc {
	return func(c *gin.Context) {
		userID := c.Request.Header.Get("X-User-ID")
		userID = strings.TrimSpace(userID)
		if userID == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
			return
		}
		c.Set(UserIDContextKey, userID)
		c.Next()
	}
}
