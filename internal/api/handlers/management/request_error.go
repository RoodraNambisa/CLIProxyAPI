package management

import "github.com/gin-gonic/gin"

// Preserve the legacy string and keep recovery decisions independent of translations.
func managementRequestError(code, legacy, message string, retryable bool) gin.H {
	return gin.H{"code": code, "error": legacy, "message": message, "retryable": retryable}
}
