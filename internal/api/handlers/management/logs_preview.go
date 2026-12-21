package management

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logpreview"
	"golang.org/x/sync/singleflight"
)

const (
	maxStoredPreviewBytes = 8 << 20
	storedPreviewTTL      = 20 * time.Second
	storedPreviewChunk    = 64 << 10
)

var storedPreviewReaders = make(chan struct{}, 4)
var storedPartHeading = regexp.MustCompile(`(?m)^=== (REQUEST INFO|HEADERS|REQUEST BODY|API (?:REQUEST|RESPONSE)(?: [0-9]{1,6})?|API ERROR RESPONSE|RESPONSE|(?:API )?WEBSOCKET TIMELINE) ===$`)

type storedPart struct {
	ID      string `json:"id"`
	Label   string `json:"label"`
	Bytes   int    `json:"bytes"`
	text    []byte
	skipped bool
}

func storedParts(clean []byte) []storedPart {
	headings := storedPartHeading.FindAllSubmatchIndex(clean, 4096)
	parts := make([]storedPart, 0, len(headings)+1)
	add := func(label string, text []byte) {
		parts = append(parts, storedPart{
			ID: strconv.Itoa(len(parts)), Label: label, Bytes: len(text), text: text,
			skipped: bytes.Contains(text, []byte("[SKIPPED: ")),
		})
	}
	if len(headings) == 0 {
		add("SUMMARY", clean)
		return parts
	}
	if first := headings[0][0]; first > 0 {
		add("SUMMARY", clean[:first])
	}
	for i, m := range headings {
		end := len(clean)
		if i+1 < len(headings) {
			end = headings[i+1][0]
		}
		add(string(clean[m[2]:m[3]]), clean[m[0]:end])
	}
	return parts
}

type storedPreview struct {
	clean  []byte
	reason string
	parts  []storedPart
}

type storedPreviewSlot struct {
	id      string
	expires time.Time
	timer   *time.Timer
	preview *storedPreview
}

// Cache only detached, redacted previews for multi-chunk browsing. The ID
// binds the directory, filename, identity, size and modification time. Slots
// expire even when idle; a hit never extends the lifetime of business data.
type storedPreviewCache struct {
	sync.Mutex
	loads  singleflight.Group
	slots  [2]storedPreviewSlot
	closed bool
}

func (cache *storedPreviewCache) close() {
	cache.Lock()
	defer cache.Unlock()
	cache.closed = true
	for i := range cache.slots {
		if t := cache.slots[i].timer; t != nil {
			t.Stop()
		}
		cache.slots[i] = storedPreviewSlot{}
	}
}

func (cache *storedPreviewCache) get(id string) *storedPreview {
	cache.Lock()
	defer cache.Unlock()
	for i := range cache.slots {
		slot := &cache.slots[i]
		if slot.id == id && time.Now().Before(slot.expires) {
			return slot.preview
		}
	}
	return nil
}

func (cache *storedPreviewCache) put(id string, preview *storedPreview) {
	if cap(preview.clean) > maxStoredPreviewBytes {
		return
	}
	cache.Lock()
	defer cache.Unlock()
	if cache.closed {
		return
	}
	slot := &cache.slots[0]
	for i := range cache.slots {
		if cache.slots[i].expires.Before(slot.expires) {
			slot = &cache.slots[i]
		}
	}
	if slot.timer != nil {
		slot.timer.Stop()
	}
	expiry := time.Now().Add(storedPreviewTTL)
	*slot = storedPreviewSlot{id: id, expires: expiry, preview: preview}
	slot.timer = time.AfterFunc(storedPreviewTTL, func() {
		cache.Lock()
		if slot.expires == expiry {
			*slot = storedPreviewSlot{}
		}
		cache.Unlock()
	})
}

// The offset always refers to a redacted representation. A partial source is
// only ever passed to Legacy with truncated=true. No handler serves raw bytes.
func (cache *storedPreviewCache) read(dir string, item logging.LogFile, browse bool) (*storedPreview, error) {
	// Always re-open, including on cache hits, to check current permissions,
	// file identity, link count and version before returning any content.
	file, err := logging.OpenLogFile(dir, item)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	if !browse || item.Size < storedPreviewChunk {
		return cleanStoredRequest(file, item, browse)
	}
	value, err, _ := cache.loads.Do(item.ID, func() (any, error) {
		if cached := cache.get(item.ID); cached != nil {
			return cached, nil
		}
		preview, errRead := cleanStoredRequest(file, item, true)
		if errRead != nil {
			return nil, errRead
		}
		cache.put(item.ID, preview)
		return preview, nil
	})
	if err != nil || !item.Unchanged(file) {
		return nil, os.ErrNotExist
	}
	return value.(*storedPreview), nil
}

func cleanStoredRequest(file *os.File, item logging.LogFile, browse bool) (*storedPreview, error) {
	raw := make([]byte, min(item.Size, maxStoredPreviewBytes))
	if _, err := io.ReadFull(file, raw); err != nil || !item.Unchanged(file) {
		return nil, os.ErrNotExist
	}
	clean, reason := logpreview.Legacy(raw, item.Size > int64(len(raw)))
	if len(clean) == 0 || !utf8.Valid(clean) || reason == "invalid_legacy" {
		if reason == "" {
			reason = "unverified"
		}
		clean = []byte(fmt.Sprintf("Request ID: %s\nBytes: %d\n[SKIPPED: %s]\n", item.RequestID, item.Size, reason))
	}
	if browse && len(clean) <= maxStoredPreviewBytes && cap(clean) > maxStoredPreviewBytes {
		trimmed := make([]byte, len(clean))
		copy(trimmed, clean)
		clean = trimmed
	}
	preview := &storedPreview{clean: clean, reason: reason}
	if browse {
		preview.parts = storedParts(clean)
	}
	return preview, nil
}

func (h *LogEndpoints) GetStoredRequestLog(c *gin.Context)    { h.serveStoredRequest(c, "detail") }
func (h *LogEndpoints) GetStoredRequestPart(c *gin.Context)   { h.serveStoredRequest(c, "part") }
func (h *LogEndpoints) ExportStoredRequestLog(c *gin.Context) { h.serveStoredRequest(c, "export") }
func (h *LogEndpoints) GetRequestLogByID(c *gin.Context)      { h.serveStoredRequest(c, "legacy-id") }
func (h *LogEndpoints) DownloadRequestErrorLog(c *gin.Context) {
	h.serveStoredRequest(c, "legacy-error")
}

func (h *LogEndpoints) serveStoredRequest(c *gin.Context, operation string) {
	c.Header("Cache-Control", "no-store")
	id := strings.TrimSpace(c.Param("id"))
	legacy := operation == "legacy-id" || operation == "legacy-error"
	if operation == "legacy-id" && id == "" {
		id = strings.TrimSpace(c.Query("id"))
	}
	if operation == "legacy-error" {
		id = c.Param("name")
	}
	if id == "" || len(id) > 255 || strings.ContainsAny(id, "/\\\x00\r\n") {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid log ID"})
		return
	}
	var part, offset, limit int
	if operation == "part" {
		var errPart, errOffset, errLimit error
		part, errPart = strconv.Atoi(c.Param("part"))
		offset, errOffset = strconv.Atoi(c.DefaultQuery("offset", "0"))
		limit, errLimit = strconv.Atoi(c.DefaultQuery("limit", strconv.Itoa(storedPreviewChunk)))
		if errPart != nil || part < 0 || strconv.Itoa(part) != c.Param("part") {
			c.JSON(http.StatusNotFound, gin.H{"error": "log part not found"})
			return
		}
		if errOffset != nil || errLimit != nil || offset < 0 || limit <= 0 || limit > 256<<10 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid log range"})
			return
		}
	}
	select {
	case storedPreviewReaders <- struct{}{}:
		defer func() { <-storedPreviewReaders }()
	default:
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "log preview busy"})
		return
	}
	idx := h.storedLogIndex(c, h.currentConfig())
	if idx == nil {
		return
	}
	var item logging.LogFile
	var found bool
	if legacy {
		suffix := "-" + id + ".log"
		if operation == "legacy-error" {
			if !strings.HasPrefix(id, "error-") || !strings.HasSuffix(id, ".log") {
				c.JSON(http.StatusNotFound, gin.H{"error": "log file not found"})
				return
			}
			// Original and synthetic names share the final ID component.
			suffix = id[strings.LastIndexByte(id, '-'):]
		}
		matches, err := idx.FindRequestMatches(c.Request.Context(), suffix, func(f logging.LogFile) bool {
			if operation == "legacy-id" {
				return f.RequestID == id
			}
			return f.Kind == logging.LogError && (f.Name == id || errorDownloadName(f) == id)
		})
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "incomplete request log index", "partial": true})
			return
		}
		if len(matches) > 1 {
			c.JSON(http.StatusConflict, gin.H{"error": "ambiguous request ID"})
			return
		}
		if len(matches) == 1 {
			item, found = matches[0], true
		}
	} else {
		item, found = idx.Request(id)
	}
	if !found {
		code := http.StatusNotFound
		if indexing, partial := idx.Progress(); !legacy && (indexing || partial) {
			code = http.StatusServiceUnavailable
		}
		c.JSON(code, gin.H{"error": "log file not found"})
		return
	}
	if operation == "detail" {
		item = idx.InspectRequest(item)
	}
	preview, err := h.previews.read(idx.Directory(), item, operation == "detail" || operation == "part")
	if err != nil {
		code := http.StatusGone
		if legacy {
			code = http.StatusNotFound
		}
		c.JSON(code, gin.H{"error": "log file no longer available"})
		return
	}
	if c.Request.Context().Err() != nil {
		return
	}
	switch operation {
	case "detail":
		c.JSON(http.StatusOK, gin.H{"item": item, "parts": preview.parts})
	case "part":
		preview.writePart(c, part, offset, limit)
	default:
		filename := item.Kind + "-" + item.RequestID + ".log"
		c.Header("Content-Disposition", `attachment; filename="`+filename+`"`)
		c.Header("X-Content-Type-Options", "nosniff")
		c.Data(http.StatusOK, "text/plain; charset=utf-8", preview.clean)
	}
}

func (p *storedPreview) writePart(c *gin.Context, part, offset, limit int) {
	if part >= len(p.parts) {
		c.JSON(http.StatusNotFound, gin.H{"error": "log part not found"})
		return
	}
	text := p.parts[part].text
	if offset > len(text) || offset < len(text) && !utf8.RuneStart(text[offset]) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid log range"})
		return
	}
	end := min(offset+limit, len(text))
	for end < len(text) && end > offset && !utf8.RuneStart(text[end]) {
		end--
	}
	if end == offset && end < len(text) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "limit too small for UTF-8 character"})
		return
	}
	out := gin.H{"text": string(text[offset:end]), "truncated": end < len(text) || p.reason == "truncated"}
	if end < len(text) {
		out["next_offset"] = end
	}
	if p.reason != "" && (p.reason != "partial" || p.parts[part].skipped) {
		out["omitted_reason"] = p.reason
	}
	c.JSON(http.StatusOK, out)
}

// Use a synthetic, non-sensitive name on the old endpoint as well. Historical
// bookmarked names still resolve by exact match against classified files.
func errorDownloadName(f logging.LogFile) string { return "error-" + f.ID + "-" + f.RequestID + ".log" }

func (h *LogEndpoints) GetRequestErrorLogs(c *gin.Context) {
	idx := h.storedLogIndex(c, h.currentConfig())
	if idx == nil {
		return
	}
	files := make([]logging.LogFile, 0)
	idx.VisitRequests(func(f logging.LogFile) bool {
		if f.Kind == logging.LogError {
			files = append(files, f)
		}
		return len(files) < 1000
	})
	list := make([]gin.H, 0, len(files))
	for _, f := range idx.ValidateRequests(files) {
		list = append(list, gin.H{"name": errorDownloadName(f), "size": f.Size, "modified": f.Modified.Unix()})
	}
	c.JSON(http.StatusOK, gin.H{"files": list})
}
