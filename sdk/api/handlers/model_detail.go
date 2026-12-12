package handlers

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

// WriteRequestedModel selects only from the authorized catalog and retains
// the exact model representation used for this client.
func WriteRequestedModel[T any](c *gin.Context, models []T, id func(T) string) bool {
	path := c.Param("model")
	if path == "" {
		return false
	}
	name := strings.TrimPrefix(path, "/")
	if name != "" {
		for _, m := range models {
			if id(m) == name {
				c.JSON(http.StatusOK, m)
				return true
			}
		}
	}
	c.JSON(http.StatusNotFound, gin.H{"error": gin.H{"message": "Model not found", "type": "invalid_request_error", "param": "model", "code": "model_not_found"}})
	return true
}
func CatalogModelID(m map[string]any) string { v, _ := m["id"].(string); return v }
