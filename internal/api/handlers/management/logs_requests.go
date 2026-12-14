package management

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/systemmetrics"
)

// A cursor cannot be moved to another instance, directory, filter or endpoint.
// In particular, a caller cannot manufacture an offset inside an unredacted line.
var logCursorKey = func() []byte {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return key
}()

func logDigest(scope string, data []byte) []byte {
	mac := hmac.New(sha256.New, logCursorKey)
	_, _ = mac.Write([]byte(scope))
	_, _ = mac.Write([]byte{0})
	_, _ = mac.Write(data)
	return mac.Sum(nil)[:16]
}

func encodeLogCursor(scope string, position any) string {
	data, _ := json.Marshal(position)
	return base64.RawURLEncoding.EncodeToString(append(data, logDigest(scope, data)...))
}

func decodeLogCursor(scope, raw string, out any) bool {
	if len(raw) > 1024 {
		return false
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(raw)
	if err != nil || len(data) <= 16 {
		return false
	}
	payload, tag := data[:len(data)-16], data[len(data)-16:]
	return hmac.Equal(tag, logDigest(scope, payload)) && json.Unmarshal(payload, out) == nil
}

func (h *Handler) storedLogIndex(c *gin.Context) *logging.LogIndex {
	c.Header("Cache-Control", "no-store")
	if h.currentConfig() == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return nil
	}
	dir := h.logDirectory()
	if strings.TrimSpace(dir) == "" {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "log directory unavailable"})
		return nil
	}
	idx := logging.DirectoryIndex(dir)
	if !idx.SyncRequests(c.Request.Context()) {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "log index unavailable"})
		return nil
	}
	return idx
}

func (h *Handler) GetLogsStatus(c *gin.Context) {
	idx := h.storedLogIndex(c)
	if idx == nil {
		return
	}
	cfg := h.currentConfig()
	commercial := h.activeCommercialMode()
	mode := "off"
	if !commercial {
		if cfg.RequestLog {
			mode = "all"
		} else if cfg.RequestErrorLogEnabled() {
			mode = "errors"
		}
	}
	status := idx.Status()
	out := gin.H{
		"request_log": cfg.RequestLog, "request_error_log": cfg.RequestErrorLogEnabled(),
		"diagnostics_detail_level": cfg.RemoteManagement.Diagnostics.ResolvedDetailLevel(),
		"commercial_mode":          commercial, "file_logging_enabled": cfg.LoggingToFile,
		"live_logs_enabled": cfg.RemoteManagement.LiveLogs.Enabled, "mode": mode,
		"retention_days": cfg.LogsRetentionDays, "max_total_size_mb": cfg.LogsMaxTotalSizeMB,
		"error_max_files": cfg.ErrorLogsMaxFiles, "request_retention_days": cfg.RequestLogRetention.Days,
		"request_max_total_size_mb": cfg.RequestLogRetention.MaxTotalSizeMB,
		"available":                 status.Available, "indexing": status.Indexing, "scanned_at": status.ScannedAt,
		"total_bytes": status.TotalBytes, "groups": status.Groups,
	}
	if !status.Available {
		if _, err := os.Lstat(idx.Directory()); os.IsNotExist(err) {
			out["directory_missing"] = true
		}
	}
	if status.Partial {
		out["partial"] = true
	}
	if status.Available {
		if fs := systemmetrics.CollectFilesystem(idx.Directory()); fs.Status == systemmetrics.FilesystemStatusOK {
			out["free_bytes"] = fs.AvailableBytes
		}
	}
	c.JSON(http.StatusOK, out)
}

type requestLogFilter struct {
	Kind, RequestID, Query, Model, AuthIndex, Path string
	Status                                         int
	From, To                                       time.Time
}

type requestLogPosition struct {
	Time time.Time `json:"t"`
	ID   string    `json:"i"`
}

func parseRequestLogFilter(c *gin.Context) (requestLogFilter, int, bool) {
	filter := requestLogFilter{Kind: c.DefaultQuery("kind", "all"), RequestID: c.Query("request_id"), Query: strings.ToLower(strings.TrimSpace(c.Query("q"))), Model: c.Query("model"), AuthIndex: c.Query("auth_index"), Path: c.Query("path")}
	if filter.Kind != "all" && filter.Kind != logging.LogRequest && filter.Kind != logging.LogError {
		return filter, 0, false
	}
	for _, s := range []string{filter.RequestID, filter.Query, filter.Model, filter.AuthIndex, filter.Path} {
		if len(s) > 256 {
			return filter, 0, false
		}
	}
	if raw := c.Query("status"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 100 || n > 599 {
			return filter, 0, false
		}
		filter.Status = n
	}
	for key, dst := range map[string]*time.Time{"from": &filter.From, "to": &filter.To} {
		if raw := c.Query(key); raw != "" {
			t, err := time.Parse(time.RFC3339Nano, raw)
			if err != nil {
				return filter, 0, false
			}
			*dst = t.UTC()
		}
	}
	limit, err := strconv.Atoi(c.DefaultQuery("limit", "50"))
	return filter, min(limit, 100), err == nil && limit > 0 && (filter.To.IsZero() || !filter.From.After(filter.To))
}

func (q requestLogFilter) matches(f logging.LogFile, partial *bool) bool {
	if q.Kind != "all" && f.Kind != q.Kind || q.RequestID != "" && f.RequestID != q.RequestID || f.Timestamp.Before(q.From) || !q.To.IsZero() && f.Timestamp.After(q.To) {
		return false
	}
	if !f.Indexed || q.Model != "" && f.Model == "" || q.AuthIndex != "" && f.AuthIndex == "" || q.Path != "" && f.Path == "" || q.Status != 0 && f.Status == 0 {
		*partial = true
	}
	if q.Model != "" && !strings.EqualFold(q.Model, f.Model) || q.Path != "" && !strings.Contains(f.Path, q.Path) || q.AuthIndex != "" && f.AuthIndex != q.AuthIndex || q.Status != 0 && f.Status != q.Status {
		return false
	}
	if q.Query == "" {
		return true
	}
	for _, s := range []string{f.RequestID, f.Path, f.Model, f.AuthIndex, f.Kind} {
		if strings.Contains(strings.ToLower(s), q.Query) {
			return true
		}
	}
	return f.Status != 0 && strings.Contains(strconv.Itoa(f.Status), q.Query)
}

// ListRequestLogs uses a descending (timestamp, ID) key, never a mutable offset.
func (h *Handler) ListRequestLogs(c *gin.Context) {
	idx := h.storedLogIndex(c)
	if idx == nil {
		return
	}
	q, limit, ok := parseRequestLogFilter(c)
	filterJSON, _ := json.Marshal(q)
	scope := "requests\x00" + idx.Directory() + "\x00" + string(filterJSON)
	var before requestLogPosition
	if raw := c.Query("cursor"); !ok || raw != "" && !decodeLogCursor(scope, raw, &before) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid log filter or cursor"})
		return
	}
	if q.Model != "" || q.Status > 0 || q.Path != "" || q.AuthIndex != "" || q.Query != "" {
		idx.StartMetadataIndex()
	}
	var total int
	var partial, indexing bool
	var page []logging.LogFile
	var match func(logging.LogFile) bool
	if q != (requestLogFilter{Kind: "all"}) {
		match = func(f logging.LogFile) bool { return q.matches(f, &partial) }
	}
	// Retry once if external deletion invalidated a row in the selected page.
	for range 2 {
		page, total, indexing = idx.RequestPage(before.Time, before.ID, limit+1, match)
		n := len(page)
		page = idx.ValidateRequests(page)
		if len(page) == n {
			break
		}
		total -= n - len(page)
		partial = true
	}
	for _, f := range page {
		partial = partial || !f.Indexed
	}
	active, incomplete := idx.Progress()
	indexing = indexing || active
	out := gin.H{"total": total, "indexing": indexing}
	if partial || indexing || incomplete {
		out["partial"] = true
	}
	if len(page) > limit {
		page = page[:limit]
		last := page[len(page)-1]
		out["next_cursor"] = encodeLogCursor(scope, requestLogPosition{last.Timestamp, last.ID})
	}
	out["items"] = page
	c.JSON(http.StatusOK, out)
}
