package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
)

const captureKeyHeader = "X-CPA-Capture-Key"

func (h *Handler) CaptureStore() *requestcapture.Store { return &h.captures }

// All snapshot writers serialize through the existing config lock. A reduced
// permission takes effect even if the management URL itself is being removed.
func (h *Handler) publishCaptureAwareConfig(next *config.Config) {
	old := h.settings.published.Swap(next)
	if old != nil && (next == nil || old.AuthDir != next.AuthDir) {
		h.credentialResources().routing.reset()
		h.oauth.cancelPending(false)
	}
	if next == nil {
		h.captures.Reset()
		return
	}
	if old == nil {
		return
	}
	a, b := old.RemoteManagement, next.RemoteManagement
	x, y := a.RequestCapture.Resolved(), b.RequestCapture.Resolved()
	tighter := func(before, after int) bool { return after > 0 && (before == 0 || after < before) }
	// The Gin access path is fixed at boot. Persisted edits are staged until
	// restart and alternate with the active path on subsequent reloads.
	if a.SecretKey != b.SecretKey || a.AllowRemote != b.AllowRemote ||
		!y.Enabled() || x.MaxMemoryMiB > y.MaxMemoryMiB || x.MaxDurationSeconds > y.MaxDurationSeconds ||
		x.MaxRetentionSeconds > y.MaxRetentionSeconds || x.MaxRecords > y.MaxRecords ||
		tighter(x.MaxRecordKiB, y.MaxRecordKiB) || tighter(x.MaxInFlight, y.MaxInFlight) {
		h.captures.Reset()
	}
}

func (h *Handler) RegisterRequestCaptureRoutes(m *gin.RouterGroup) {
	g := m.Group("/request-captures", func(c *gin.Context) {
		if h.sentinelOnly {
			captureError(c, requestcapture.ErrForbidden)
			return
		}
		c.Header("Cache-Control", "private, no-store")
		c.Header("X-Content-Type-Options", "nosniff")
		c.Next()
	})
	g.GET("/current", h.captureStatus)
	g.POST("", h.startCapture)
	g.DELETE("/:session", func(c *gin.Context) {
		if err := h.captures.Destroy(c.Param("session"), c.GetHeader(captureKeyHeader), c.Query("confirm") == "destroy"); err != nil {
			captureError(c, err)
			return
		}
		h.captureStatus(c)
	})
	g.POST("/:session/stop", h.captureOwner(func(c *gin.Context, s *requestcapture.Session) { s.Stop(); h.captureStatus(c) }))
	g.DELETE("/:session/records", h.captureOwner(func(c *gin.Context, s *requestcapture.Session) { s.Clear(); h.captureStatus(c) }))
	g.GET("/:session/records", h.captureOwner(listCaptures))
	g.GET("/:session/events", h.captureOwner(captureEvents))
	g.GET("/:session/records/:id", h.captureOwner(func(c *gin.Context, s *requestcapture.Session) {
		v, err := s.Detail(c.Param("id"))
		if err != nil {
			captureError(c, err)
			return
		}
		if c.Request.Context().Err() == nil {
			c.JSON(http.StatusOK, v)
		}
	}))
	g.GET("/:session/records/:id/parts/:part", h.captureOwner(capturePart))
	g.GET("/:session/records/:id/export", h.captureOwner(downloadCapture))
}
func captureError(c *gin.Context, err error) {
	status := http.StatusBadRequest
	switch err {
	case requestcapture.ErrForbidden:
		status = http.StatusForbidden
	case requestcapture.ErrConflict:
		status = http.StatusConflict
	case requestcapture.ErrGone:
		status = http.StatusGone
	case requestcapture.ErrBusy:
		status = http.StatusTooManyRequests
	default:
		err = requestcapture.ErrInvalid
	}
	c.AbortWithStatusJSON(status, gin.H{"error": err.Error()})
}
func (h *Handler) captureOwner(next func(*gin.Context, *requestcapture.Session)) gin.HandlerFunc {
	return func(c *gin.Context) {
		cfg := h.currentConfig()
		if cfg == nil || !cfg.RemoteManagement.RequestCapture.Enabled() {
			captureError(c, requestcapture.ErrForbidden)
			return
		}
		s, err := h.captures.Lookup(c.Param("session"), c.GetHeader(captureKeyHeader))
		if err != nil {
			captureError(c, err)
			return
		}
		if c.Request.Method == http.MethodGet {
			readers, release, err := s.BeginRead()
			if err != nil {
				captureError(c, err)
				return
			}
			defer release()
			ctx, cancel := context.WithCancel(c.Request.Context())
			detach := context.AfterFunc(readers, cancel)
			defer detach()
			defer cancel()
			c.Request = c.Request.WithContext(ctx)
			rc := http.NewResponseController(c.Writer)
			_ = rc.SetWriteDeadline(time.Now().Add(15 * time.Second))
			defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()
		}
		next(c, s)
	}
}
func (h *Handler) captureStatus(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		captureError(c, requestcapture.ErrForbidden)
		return
	}
	lim := cfg.RemoteManagement.RequestCapture.Resolved()
	instance, info := h.captures.Current(c.GetHeader(captureKeyHeader))
	c.JSON(http.StatusOK, gin.H{"allowed": lim.Enabled(), "instance_id": instance, "session": info,
		"limits": gin.H{"max_duration_seconds": lim.MaxDurationSeconds, "max_retention_seconds": lim.MaxRetentionSeconds,
			"max_records": lim.MaxRecords, "max_memory_mib": lim.MaxMemoryMiB, "max_record_kib": lim.MaxRecordKiB, "max_in_flight": lim.MaxInFlight}})
}
func (h *Handler) startCapture(c *gin.Context) {
	var opt requestcapture.Options
	decoder := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 64<<10))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&opt) != nil || !errors.Is(decoder.Decode(new(any)), io.EOF) {
		captureError(c, requestcapture.ErrInvalid)
		return
	}
	cfg := h.currentConfig()
	if cfg == nil {
		captureError(c, requestcapture.ErrForbidden)
		return
	}
	h.settings.mu.Lock()
	// A concurrent config publication may have invalidated the permission.
	if h.settings.published.Load() != cfg {
		h.settings.mu.Unlock()
		captureError(c, requestcapture.ErrConflict)
		return
	}
	_, err := h.captures.Start(c.GetHeader(captureKeyHeader), opt, cfg.RemoteManagement.RequestCapture)
	h.settings.mu.Unlock()
	if err != nil {
		captureError(c, err)
		return
	}
	h.captureStatus(c)
}

func captureQuery(c *gin.Context) (requestcapture.Query, error) {
	limit, e1 := strconv.Atoi(c.DefaultQuery("limit", "50"))
	offset, e2 := strconv.Atoi(c.DefaultQuery("offset", "0"))
	failed, e3 := strconv.ParseBool(c.DefaultQuery("failed", "false"))
	if e1 != nil || e2 != nil || e3 != nil || limit < 1 {
		return requestcapture.Query{}, requestcapture.ErrInvalid
	}
	return requestcapture.Query{Limit: limit, Offset: offset, Failed: failed, Search: c.Query("q"), RequestID: c.Query("request_id")}, nil
}
func listCaptures(c *gin.Context, s *requestcapture.Session) {
	q, err := captureQuery(c)
	if err != nil {
		captureError(c, err)
		return
	}
	v, err := s.List(q)
	if err != nil {
		captureError(c, err)
		return
	}
	if c.Request.Context().Err() == nil {
		c.JSON(http.StatusOK, v)
	}
}
func capturePart(c *gin.Context, s *requestcapture.Session) {
	offset, e1 := strconv.ParseInt(c.DefaultQuery("offset", "0"), 10, 64)
	limit, e2 := strconv.Atoi(c.DefaultQuery("limit", "65536"))
	if e1 != nil || e2 != nil {
		captureError(c, requestcapture.ErrInvalid)
		return
	}
	page, err := s.Read(c.Param("id"), c.Param("part"), offset, limit)
	if err != nil {
		captureError(c, err)
		return
	}
	defer page.Release()
	if c.Request.Context().Err() == nil {
		c.JSON(http.StatusOK, page)
	}
}

// A bounded subscription delivers summaries only and never waits on a producer.
func captureEvents(c *gin.Context, s *requestcapture.Session) {
	q, err := captureQuery(c)
	if err != nil {
		captureError(c, err)
		return
	}
	var sent uint64
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	ping := time.NewTicker(10 * time.Second)
	defer ping.Stop()
	controller := http.NewResponseController(c.Writer)
	defer func() { _ = controller.SetWriteDeadline(time.Time{}) }()
	for {
		if s.Version() != sent {
			v, errList := s.List(q)
			if errList != nil {
				if sent == 0 {
					captureError(c, errList)
				}
				return
			}
			if sent == 0 {
				c.Header("Content-Type", "text/event-stream")
				c.Header("X-Accel-Buffering", "no")
			}
			info := s.Info(c.GetHeader(captureKeyHeader))
			data, _ := json.Marshal(struct {
				requestcapture.Result
				Session requestcapture.SessionInfo `json:"session"`
			}{v, info})
			_ = controller.SetWriteDeadline(time.Now().Add(15 * time.Second))
			if _, errWrite := fmt.Fprintf(c.Writer, "event: records\ndata: %s\n\n", data); errWrite != nil || controller.Flush() != nil {
				return
			}
			sent = v.Version
		}
		select {
		case <-s.Done():
			return
		case <-c.Request.Context().Done():
			return
		case <-tick.C:
		case <-ping.C:
			_ = controller.SetWriteDeadline(time.Now().Add(15 * time.Second))
			if _, e := io.WriteString(c.Writer, ": ping\n\n"); e != nil || controller.Flush() != nil {
				return
			}
		}
	}
}

// The descriptor fixes the visible lengths. Every subsequent page checks the
// record again so a revoked session cannot retain a large download snapshot.
func downloadCapture(c *gin.Context, s *requestcapture.Session) {
	id := c.Param("id")
	d, err := s.Detail(id)
	if err != nil {
		captureError(c, err)
		return
	}
	c.Header("Content-Disposition", `attachment; filename="capture-`+d.Record.ID+`.json"`)
	c.Header("Content-Type", "application/json; charset=utf-8")
	rc := http.NewResponseController(c.Writer)
	defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()
	write := func(v string) bool {
		if c.Request.Context().Err() != nil {
			return false
		}
		_ = rc.SetWriteDeadline(time.Now().Add(15 * time.Second))
		_, e := io.WriteString(c.Writer, v)
		return e == nil
	}
	meta, _ := json.Marshal(d)
	if !write(`{"detail":` + string(meta) + `,"content":{`) {
		return
	}
	for i, p := range d.Parts {
		if i > 0 && !write(",") {
			return
		}
		if !write(`"` + p.ID + `":"`) {
			return
		}
		for pos := int64(0); pos < p.Retained; {
			if c.Request.Context().Err() != nil {
				return
			}
			page, e := s.Read(id, p.ID, pos, 64<<10)
			if e != nil {
				return
			}
			text := page.Text[:min(int64(len(page.Text)), p.Retained-pos)]
			b, _ := json.Marshal(text)
			advanced := int64(len(text))
			sent := advanced > 0 && write(string(b[1:len(b)-1]))
			page.Release()
			if !sent {
				return
			}
			pos += advanced
		}
		if !write(`"`) {
			return
		}
	}
	// A download interrupted after its first page must not look complete.
	_ = write(`},"complete":true}`)
}
