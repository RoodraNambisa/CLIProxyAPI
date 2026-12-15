package management

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (h *Handler) GetRoutingSessionBindings(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	page, errPage := strconv.Atoi(c.DefaultQuery("page", "1"))
	size, errSize := strconv.Atoi(c.DefaultQuery("page_size", "50"))
	if errPage != nil || page < 1 || page > 1_000_000 || errSize != nil || size < 1 || size > 200 {
		c.JSON(400, gin.H{"error": "invalid page or page_size"})
		return
	}
	query := strings.TrimSpace(c.Query("search"))
	index := strings.TrimSpace(c.Query("auth_index"))
	if len(query) > 256 || len(index) > 512 {
		c.JSON(400, gin.H{"error": "search or index too long"})
		return
	}
	m := h.routingSnapshot().manager
	if c.Request.Context().Err() != nil {
		return
	}
	rows, enabled := m.SessionBindings(index)
	names := make(map[string]auth.CredentialDisplay)
	if query != "" {
		needle := strings.ToLower(query)
		var suffix string
		if number, err := strconv.ParseUint(strings.TrimPrefix(query, "#"), 10, 64); err == nil && number > 0 {
			// Decimal binding numbers are display-only. Deletion always uses the full handle.
			suffix = "." + strconv.FormatUint(number, 16)
		}
		matched := make(map[string]bool)
		kept := rows[:0]
		for i, row := range rows {
			if i%256 == 0 && c.Request.Context().Err() != nil {
				return
			}
			yes, seen := matched[row.AuthIndex]
			if !seen {
				yes = strings.Contains(strings.ToLower(row.AuthIndex), needle)
				if !yes {
					if d, ok := m.CredentialDisplayByIndex(row.AuthIndex); ok {
						yes = strings.Contains(strings.ToLower(d.Name), needle) || strings.Contains(strings.ToLower(d.Email), needle) || strings.Contains(strings.ToLower(d.File), needle) || strings.Contains(strings.ToLower(d.Provider), needle)
					}
				}
				matched[row.AuthIndex] = yes
			}
			if yes || strings.Contains(strings.ToLower(row.Model), needle) || strings.Contains(strings.ToLower(row.Provider), needle) || strings.EqualFold(row.SessionID, query) || (suffix != "" && strings.HasSuffix(row.SessionID, suffix)) {
				kept = append(kept, row)
			}
		}
		rows = kept
	}
	start := min(len(rows), (page-1)*size)
	items := rows[start:min(len(rows), start+size)]
	addName := func(key string) {
		if _, seen := names[key]; key != "" && !seen {
			if d, ok := m.CredentialDisplayByIndex(key); ok {
				names[key] = d
			}
		}
	}
	addName(index)
	for _, r := range items {
		addName(r.AuthIndex)
	}
	c.JSON(200, gin.H{"enabled": enabled, "items": items, "names": names, "total": len(rows), "page": page, "page_size": size})
}

func (h *Handler) UnbindRoutingSession(c *gin.Context) {
	var body struct {
		SessionID string `json:"session_id"`
		AuthIndex string `json:"auth_index"`
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4096)
	if c.ShouldBindJSON(&body) != nil || (strings.TrimSpace(body.AuthIndex) == "") == (strings.TrimSpace(body.SessionID) == "") {
		c.JSON(400, gin.H{"error": "provide exactly one of session_id or auth_index"})
		return
	}
	c.JSON(200, gin.H{"removed": h.routingSnapshot().manager.UnbindSession(strings.TrimSpace(body.SessionID), strings.TrimSpace(body.AuthIndex))})
}
