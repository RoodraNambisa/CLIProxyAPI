package management

import (
	"cmp"
	"slices"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type routingCredentialOption struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Provider string `json:"provider"`
	Priority int    `json:"priority"`
	Disabled bool   `json:"disabled"`
}

// GetRoutingCredentialOptions lists only local non-secret identity metadata.
// It includes every provider and never queries quota or refreshes credentials.
func (h *Handler) GetRoutingCredentialOptions(c *gin.Context) {
	h.mu.Lock()
	manager := h.authManager
	h.mu.Unlock()
	if manager == nil {
		c.JSON(503, gin.H{"error": "credential manager unavailable"})
		return
	}
	_, summaries := manager.ManagementAuthCatalogSnapshot()
	options := make([]routingCredentialOption, 0, len(summaries))
	for _, a := range summaries {
		if a == nil || auth.IsRetiredGeminiCLIAuth(a) || auth.ChatGPTWebAuthRetainedForDependents(a) {
			continue
		}
		id := strings.TrimSpace(a.Index)
		if id == "" {
			id = a.ID
		}
		name := a.FileName
		if name == "" {
			name = a.Label
		}
		if name == "" {
			name = id
		}
		priority, _ := strconv.Atoi(strings.TrimSpace(a.Attributes["priority"]))
		options = append(options, routingCredentialOption{ID: id, Name: name, Provider: a.Provider, Priority: priority, Disabled: a.Disabled || a.Status == auth.StatusDisabled})
	}
	slices.SortFunc(options, func(a, b routingCredentialOption) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	c.JSON(200, gin.H{"credentials": options})
}

// LookupRoutingCredentials resolves only visible rows or a page of search
// results. The original GET is retained for older settings editors.
func (h *Handler) LookupRoutingCredentials(c *gin.Context) {
	var q struct {
		Indexes []string `json:"indexes"`
		Search  string   `json:"search"`
		Page    int      `json:"page"`
		Size    int      `json:"page_size"`
	}
	if !decodeRoutingRequest(c, &q) {
		return
	}
	direct := q.Indexes != nil
	invalidPage := q.Page < 1 || q.Page > 1_000_000 || q.Size < 1 || q.Size > maxAuthFilesPageSize
	if (direct && (len(q.Indexes) > 200 || q.Search != "" || q.Page != 0 || q.Size != 0)) ||
		(!direct && (invalidPage || len(q.Search) > maxAuthFilesFilterLength || strings.ContainsAny(q.Search, "\r\n\x00"))) {
		c.JSON(400, gin.H{"error": "provide indexes or a paged search"})
		return
	}
	manager := h.routingSnapshot().manager
	if manager == nil {
		c.JSON(503, gin.H{"error": "credential manager unavailable"})
		return
	}
	labels := make(map[string]auth.CredentialDisplay)
	if direct {
		for _, key := range q.Indexes {
			if len(key) > 512 || strings.ContainsAny(key, "\r\n\x00") {
				c.JSON(400, gin.H{"error": "invalid credential reference"})
				return
			}
			if _, seen := labels[key]; !seen {
				if d, ok := manager.CredentialDisplayByIndex(key); ok {
					labels[key] = d
				}
			}
		}
		c.JSON(200, gin.H{"names": labels})
		return
	}
	// Share the credential page's bounded catalog cache. Never return raw file records.
	entries := h.cachedAuthFileRecords(manager, authFilesListQuery{
		includeConfig: true, source: credentialDirectorySource, search: strings.ToLower(strings.TrimSpace(q.Search)),
	}).matched
	keys := make([]string, 0, q.Size)
	start := min(len(entries), (q.Page-1)*q.Size)
	for _, entry := range entries[start:min(len(entries), start+q.Size)] {
		id := entry.auth.Index
		if d, ok := manager.CredentialDisplayByIndex(id); ok {
			labels[id] = d
			keys = append(keys, id)
		}
	}
	c.JSON(200, gin.H{"names": labels, "indexes": keys, "total": len(entries)})
}

// Internal cache namespace. Public auth-file queries cannot select this source.
const credentialDirectorySource = "credential-options"

func credentialDirectory(records []*authFileListRecord) []*authFileListRecord {
	// Ambiguity must be detected before applying any search term. A matching
	// name on just one of two owners does not make a reference unique.
	type option struct {
		row  *authFileListRecord
		name string
	}
	byID := make(map[string]*authFileListRecord, len(records))
	for _, row := range records {
		if row == nil || row.auth == nil || row.auth.Index == "" {
			continue
		}
		id := row.auth.Index
		if _, seen := byID[id]; seen {
			byID[id] = nil
			continue
		}
		byID[id] = row
	}
	options := make([]option, 0, len(byID))
	for _, row := range byID {
		if row == nil || auth.IsRetiredGeminiCLIAuth(row.auth) || auth.ChatGPTWebAuthRetainedForDependents(row.auth) {
			continue
		}
		a := row.auth
		name := strings.TrimSpace(a.Label)
		if name == "" || name == a.ID || strings.EqualFold(name, a.Provider) || strings.EqualFold(name, a.Provider+"-apikey") {
			name = cmp.Or(a.Attributes["config_parent_name"], authEmail(a), a.FileName, a.Provider)
		}
		options = append(options, option{row, strings.ToLower(name)})
	}
	slices.SortFunc(options, func(a, b option) int {
		return cmp.Or(cmp.Compare(a.name, b.name), cmp.Compare(a.row.auth.Index, b.row.auth.Index))
	})
	ordered := make([]*authFileListRecord, len(options))
	for i, item := range options {
		ordered[i] = item.row
	}
	return ordered
}

func filterCredentialDirectory(records []*authFileListRecord, q authFilesListQuery) authFilesCachedQuery {
	result := authFilesCachedQuery{key: authFilesQueryCacheKey(q)}
	if q.search == "" {
		result.matched = records
		return result
	}
	for _, row := range records {
		a := row.auth
		// Restrict lookup to credential identity fields. Notes, error details
		// and configuration values are not part of this picker.
		for _, value := range [...]string{a.Index, a.Provider, a.Label, a.FileName, authEmail(a), a.Attributes["config_parent_name"]} {
			if strings.Contains(strings.ToLower(value), q.search) {
				result.matched = append(result.matched, row)
				break
			}
		}
	}
	return result
}
