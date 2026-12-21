package management

import (
	"errors"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialedit"
	"net/http"
)

func providerKeyTarget(c *gin.Context) credentialedit.KeyTarget {
	target := credentialedit.KeyTarget{Key: c.Query("api-key"), Index: c.Query("index")}
	if url, exists := c.GetQuery("base-url"); exists {
		target.BaseURL = &url
	}
	return target
}

// The Gemini-compatible endpoints return 404 for missing keys. Other legacy
// families allow repeated deletes and still normalize the list on success.
type missingKeyPolicy bool

const (
	ignoreMissingKey missingKeyPolicy = false
	rejectMissingKey missingKeyPolicy = true
)

func allowProviderDelete(c *gin.Context, err error, policy missingKeyPolicy) bool {
	switch {
	case err == nil:
		return true
	case errors.Is(err, credentialedit.ErrNotFound):
		if policy == ignoreMissingKey {
			return true
		}
		c.JSON(http.StatusNotFound, gin.H{"error": "item not found"})
	case errors.Is(err, credentialedit.ErrAmbiguousKey):
		c.JSON(http.StatusBadRequest, gin.H{"error": "multiple items match api-key; base-url is required"})
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing api-key or index"})
	}
	return false
}
