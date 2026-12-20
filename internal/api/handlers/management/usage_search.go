package management

import (
	"net/http"
	"strings"
	"unicode"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// A search may contain an email address or a correlation ID. Keep it out of
// URLs, access logs, cache keys shared by intermediaries and error messages.
func usageSearchText(c *gin.Context) (string, bool) {
	_, q := c.GetQueryArray("q")
	_, search := c.GetQueryArray("search")
	text, ok := decodeUsageFilter(c.Request.Header.Values(usageSearchHeader), maxUsageAuthSearchBytes)
	if !ok || q || search {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid usage search"})
		return "", false
	}
	return text, true
}

type detailFilters struct {
	stats          *usage.RequestStatistics
	search, caller bool
	privateSource  bool
	labels         map[string]string
	auths          map[string]usageAuthInfo
	sourceManager  *coreauth.Manager
	redactor       *usageIdentityRedactor
}

func validUsageCaller(id string) bool {
	if len(id) != 32 {
		return false
	}
	for i := range len(id) {
		if b := id[i]; (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}

func (h *Handler) prepareDetailSearch(c *gin.Context, q *usage.DetailQuery) (detailFilters, bool) {
	f := detailFilters{stats: h.usageStatisticsSnapshot()}
	text, ok := usageSearchText(c)
	if !ok {
		return f, false
	}
	values, supplied := c.GetQueryArray("caller_id")
	_, hasAPI := c.GetQueryArray("api")
	if supplied && (len(values) != 1 || !validUsageCaller(values[0]) || hasAPI) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid caller_id"})
		return f, false
	}
	f.search, f.caller = text != "", supplied
	if headers := c.Request.Header.Values(usageSourceHeader); len(headers) > 0 {
		raw, valid := decodeUsageFilter(headers, maxUsageSourceBytes)
		if _, inURL := c.GetQueryArray("source"); inURL || !valid {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid usage source"})
			return f, false
		}
		q.Source, f.privateSource = raw, true
	}
	if !f.search && !supplied && !f.privateSource {
		// Ordinary pages only need the indexes that occur in the result.
		f.sourceManager = h.routingSnapshot().manager
		if q.RequestPath != "" {
			f.labels = h.routeShapedCallerKeys()
			q.CallerLabels = f.labels
		}
		return f, true
	}
	if c.Request.Context().Err() != nil {
		c.Status(http.StatusRequestTimeout)
		return f, false
	}
	f.auths = h.usageAuthInfoByIndex()
	var err error
	f.labels, err = h.usageCallerLabelsContext(c.Request.Context(), f.stats)
	if err != nil {
		c.Status(http.StatusRequestTimeout)
		return f, false
	}
	q.CallerLabels = f.labels
	q.Search = usage.NewDetailSearch(text)
	if f.search {
		f.redactor, err = h.usageIdentityRedactor(c.Request.Context(), f.stats)
		if err != nil {
			c.Status(http.StatusRequestTimeout)
			return f, false
		}
		if f.redactor != nil {
			q.Search.WithholdSource = f.redactor.contains
		}
		for index, info := range f.auths {
			if c.Request.Context().Err() != nil {
				c.Status(http.StatusRequestTimeout)
				return f, false
			}
			f.addSearchCredential(q.Search, index, info)
		}
	}
	for api, label := range f.labels {
		id := admission.KeyID(api)
		if supplied && values[0] == id {
			q.API = api
		}
		if f.search {
			q.Search.MatchCaller(api, id, label)
		}
	}
	// A missing caller must not widen the query or skip continuation validation.
	q.RequireCaller = supplied
	return f, true
}

// Most path filters do not need the caller catalog. Only configured keys
// indistinguishable from the old "METHOD /route" fallback need an exception.
func (h *Handler) routeShapedCallerKeys() map[string]string {
	cfg := h.currentConfig()
	if cfg == nil {
		return nil
	}
	var keys map[string]string
	add := func(api string) {
		api = strings.TrimSpace(api)
		if _, path := usage.LegacyRequestRoute(api); path == "" {
			return
		}
		if keys == nil {
			keys = make(map[string]string)
		}
		keys[api] = usageCallerLabel(api, "")
	}
	for _, api := range cfg.APIKeys {
		add(api)
	}
	for i := range cfg.APIKeyGroups {
		add(cfg.APIKeyGroups[i].APIKey)
	}
	return keys
}

func (info usageAuthInfo) keyAccount() bool {
	return strings.EqualFold(info.AccountType, "api_key") || strings.EqualFold(info.AccountType, "apikey") || strings.EqualFold(info.AccountType, "api-key")
}

// API-key credentials may carry the key itself as the account name. Only
// search human-readable names or the safe, recorded credential index.
func (f detailFilters) addSearchCredential(search *usage.DetailSearch, index string, info usageAuthInfo) {
	f.redactor.redact(&info)
	if info.keyAccount() || info.SourceWithheld {
		search.ExcludeKeySource(index)
	}
	for _, value := range info.searchFields() {
		if value != "" && f.labels[value] == "" {
			search.MatchCredential(index, value)
		}
	}
}

func usageSearchFileName(name string) string {
	return name[strings.LastIndexAny(name, "/\\")+1:]
}

// The credential picker and the free text search use identical identities.
// Managed provider IDs may include slashes. File credentials contribute only
// their basename, never the local directory.
func (info usageAuthInfo) searchFields() [9]string {
	id, name, account := info.ID, info.Name, info.Account
	if info.ConfigID == "" {
		id, name = usageSearchFileName(id), usageSearchFileName(name)
	}
	if info.keyAccount() {
		account = ""
	}
	fields := [...]string{name, info.Email, info.Label, info.Provider, id, account, info.ConfigID, info.ParentID, info.ParentName}
	for i, field := range fields {
		value := strings.TrimSpace(field)
		if value == "" || len(value) > 512 || strings.IndexFunc(value, unicode.IsControl) >= 0 {
			fields[i] = ""
			continue
		}
		lower := strings.ToLower(value)
		if strings.Contains(lower, "://") || strings.HasPrefix(lower, "sk-") || strings.HasPrefix(lower, "bearer ") || strings.HasPrefix(lower, "/") || strings.Contains(lower, "\\") {
			value = ""
		}
		fields[i] = value
	}
	return fields
}

// Searches already have a catalog snapshot. For an ordinary page, check
// only its distinct indexes and retain no credential data in the lookup.
func (f detailFilters) sourceWithheld(index string, checked map[string]bool) bool {
	if f.sourceManager == nil {
		return f.auths[index].SourceWithheld
	}
	if blocked, ok := checked[index]; ok {
		return blocked
	}
	info, _ := f.sourceManager.UsageAuthInfoByIndex(index)
	// On ordinary pages the raw upstream key can itself be the recorded
	// source. The picker also withholds sources for key-backed credentials.
	blocked := info.SourceWithheld || usageAuthInfo(info).keyAccount()
	checked[index] = blocked
	return blocked
}

func (f detailFilters) apply(page *usage.DetailPage) {
	page.SearchApplied = f.search
	page.CallerFilterApplied = f.caller
	page.SourceHeaderApplied = f.privateSource
	filtered := f.search || f.caller || f.privateSource
	checked := make(map[string]bool)
	for i := range page.Items {
		row := &page.Items[i]
		index := strings.TrimSpace(row.AuthIndex)
		api := row.API
		if label := f.labels[api]; label != "" && !row.APIFallback {
			row.API = label
		} else if method, path := usage.LegacyRequestRoute(api); path != "" && label == "" {
			if filtered && row.RequestPath == "" {
				row.RequestMethod, row.RequestPath = method, path
			}
		} else if row.APIFallback {
			// A provider fallback groups SDK traffic but identifies no caller.
			row.API = ""
		} else if api != "" {
			row.API = usageCallerLabel(api, "")
		}
		if row.Source == "" || row.SourceMasked {
			continue
		}
		source := strings.TrimSpace(row.Source)
		switch {
		case index != "" && f.sourceWithheld(index, checked):
			// A withheld account can contain a secret even in its suffix.
			row.Source = "••••"
		case row.APIFallback && source == api && row.API == "":
			row.Source = "••••"
		case f.labels[source] != "":
			row.Source = f.labels[source]
		case source == api && row.API != api:
			row.Source = row.API
		case f.redactor.contains(source):
			row.Source = "••••"
		case !filtered:
			continue
		default:
			info := f.auths[index]
			fromAccount := row.SourceIsAccount || (source != "" && (info.Email == source || info.Account == source))
			if fromAccount && !info.keyAccount() && usage.DisplayableAccountSource(row.Source) {
				continue
			}
			row.Source = usageCallerLabel(row.Source, "")
		}
		row.SourceMasked, row.SourceIsAccount = true, false
	}
}
