package usage

import (
	"context"
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageMetadataToleratesPartialHTTPCarrier(t *testing.T) {
	c := &gin.Context{Request: &http.Request{Method: http.MethodGet}}
	src := context.WithValue(t.Context(), "gin", c)
	if !resolveSuccess(src) || resolveAPIIdentifier(src, coreusage.Record{Provider: "test"}) != "test" {
		t.Fatal("incomplete HTTP context overrode the record")
	}
	detached := compactUsageContext(src)
	if detached.Value("gin") != nil {
		t.Fatal("dispatcher retained a pooled HTTP context")
	}
}
