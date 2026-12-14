package logging

import (
	"net/http"
	"net/netip"
	"strings"

	"github.com/gin-gonic/gin"
)

// ResolveClientIP returns the address captured before the request was
// dispatched. Policy, usage and access logs must all use the same address.
func ResolveClientIP(c *gin.Context) string {
	if c == nil || c.Request == nil {
		return ""
	}
	if state, ok := c.Request.Context().Value(requestCredentialKey{}).(*requestCredential); ok {
		return state.clientIP
	}
	return resolveInboundIP(c)
}

func resolveInboundIP(c *gin.Context) string {
	// HTTP permits a proxy chain to span multiple field lines. Gin uses only
	// Header.Get, so give it one ordered chain on that uncommon path. Never
	// modify the request or combine ambiguous single-address X-Real-IP values.
	lines := c.Request.Header.Values("X-Forwarded-For")
	if len(lines) > 1 || len(c.Request.Header.Values("X-Real-Ip")) > 1 {
		view := c.Copy()
		view.Request = &http.Request{
			RemoteAddr: c.Request.RemoteAddr,
			Header:     http.Header{"X-Forwarded-For": {strings.Join(lines, ",")}},
		}
		c = view
	}
	raw := strings.TrimSpace(c.ClientIP())
	addr, err := netip.ParseAddr(raw)
	if err != nil || addr.Zone() != "" {
		return directIP(c)
	}
	// A forwarded loopback or link-local address cannot confer local
	// privileges. Collapse textual aliases into one key for each client.
	addr = addr.Unmap()
	if !addr.IsGlobalUnicast() {
		return directIP(c)
	}
	if addr.Is4() && !strings.Contains(raw, ":") {
		// Gin can return a substring of a long chain. Retain only the
		// address when it may live in history or the management counters.
		if len(lines) > 1 || len(lines) == 1 && len(lines[0]) > len(raw) {
			return strings.Clone(raw)
		}
		return raw
	}
	return addr.String()
}

func directIP(c *gin.Context) string {
	addr, err := netip.ParseAddr(c.RemoteIP())
	if err != nil {
		return ""
	}
	return addr.Unmap().String()
}
