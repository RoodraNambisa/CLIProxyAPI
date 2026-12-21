package usage

import (
	"context"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// The dispatcher can outlive a request. Keep only the small metadata needed by
// this plugin, never a Gin writer, request body, cancellation tree or headers.
// SDK subscribers still receive the original context if they are registered.
type failedPublicationKey struct{}

func compactUsageContext(ctx context.Context) context.Context {
	base := context.Background()
	if ctx == nil {
		return base
	}
	if meta, ok := coreusage.RequestMetadataFromContext(ctx); ok {
		// Metadata values can be short substrings of a much larger request.
		meta.APIIdentifier = strings.Clone(meta.APIIdentifier)
		meta.ClientIP = strings.Clone(meta.ClientIP)
		meta.Method = strings.Clone(meta.Method)
		meta.Path = strings.Clone(meta.Path)
		return coreusage.WithRequestMetadata(base, meta)
	}
	if ginCtx, ok := ctx.Value("gin").(*gin.Context); ok && ginCtx != nil {
		id := resolveAPIIdentifier(ctx, coreusage.Record{})
		if id == "unknown" {
			id = ""
		}
		if ginCtx.Writer != nil && !resolveSuccess(ctx) {
			base = context.WithValue(base, failedPublicationKey{}, true)
		}
		return coreusage.WithRequestMetadata(base, coreusage.RequestMetadata{APIIdentifier: strings.Clone(id), ClientIP: strings.Clone(resolveClientIP(ctx))})
	}
	return base
}

func resolveAPIIdentifier(ctx context.Context, record coreusage.Record) string {
	if metadata, ok := coreusage.RequestMetadataFromContext(ctx); ok {
		if metadata.APIIdentifier != "" {
			return metadata.APIIdentifier
		}
		if record.Provider != "" {
			return record.Provider
		}
		return "unknown"
	}
	if ctx != nil {
		if ginCtx, ok := ctx.Value("gin").(*gin.Context); ok && ginCtx != nil {
			path := ginCtx.FullPath()
			if path == "" && ginCtx.Request != nil && ginCtx.Request.URL != nil {
				path = ginCtx.Request.URL.Path
			}
			method := ""
			if ginCtx.Request != nil {
				method = ginCtx.Request.Method
			}
			if path != "" {
				if method != "" {
					return method + " " + path
				}
				return path
			}
		}
	}
	if record.Provider != "" {
		return record.Provider
	}
	return "unknown"
}

func resolveSuccess(ctx context.Context) bool {
	// Captured HTTP requests use the producer's explicit Record.Failed outcome.
	// The consumer may run before headers are written or after Gin is reused.
	if _, captured := coreusage.RequestMetadataFromContext(ctx); captured {
		return true
	}
	if ctx == nil {
		return true
	}
	ginCtx, ok := ctx.Value("gin").(*gin.Context)
	if !ok || ginCtx == nil || ginCtx.Writer == nil {
		return true
	}
	status := ginCtx.Writer.Status()
	if status == 0 {
		return true
	}
	return status < httpStatusBadRequest
}

func resolveClientIP(ctx context.Context) string {
	if metadata, ok := coreusage.RequestMetadataFromContext(ctx); ok {
		return metadata.ClientIP
	}
	if ctx == nil {
		return ""
	}
	ginCtx, ok := ctx.Value("gin").(*gin.Context)
	if !ok || ginCtx == nil || ginCtx.Request == nil || ginCtx.Request.URL == nil {
		return ""
	}
	return logging.ResolveClientIP(ginCtx)
}

const httpStatusBadRequest = 400
