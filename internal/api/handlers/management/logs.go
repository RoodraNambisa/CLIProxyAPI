package management

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
)

const defaultLogFileName = logging.MainLogName

// StreamLogs streams filtered, redacted in-memory log events over SSE.
func (h *Handler) StreamLogs(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler unavailable"})
		return
	}
	filter, cursor, errFilter := parseLiveLogFilter(c)
	if errFilter != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errFilter.Error()})
		return
	}
	subscription, errSubscribe := logging.GlobalLiveLogBroker().Subscribe(filter, cursor)
	if errSubscribe != nil {
		switch {
		case errors.Is(errSubscribe, logging.ErrLiveLogsDisabled):
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "live logs disabled"})
		case errors.Is(errSubscribe, logging.ErrLiveLogConnectionLimit):
			c.JSON(http.StatusTooManyRequests, gin.H{"error": "live log connection limit reached"})
		default:
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to open live log stream"})
		}
		return
	}
	defer subscription.Close()

	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "streaming unsupported"})
		return
	}
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-store")
	c.Header("Connection", "keep-alive")
	c.Header("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)
	if _, errWrite := c.Writer.Write([]byte("retry: 1000\n\n")); errWrite != nil {
		return
	}
	flusher.Flush()

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-c.Request.Context().Done():
			return
		case <-heartbeat.C:
			if _, errWrite := c.Writer.Write([]byte(": heartbeat\n\n")); errWrite != nil {
				return
			}
			flusher.Flush()
		case frame, open := <-subscription.Frames:
			if !open {
				return
			}
			if errWrite := writeLiveLogFrame(c, frame); errWrite != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func parseLiveLogFilter(c *gin.Context) (logging.LiveLogFilter, uint64, error) {
	filter := logging.LiveLogFilter{
		Contains:  c.Query("contains"),
		RequestID: c.Query("request_id"),
		Provider:  c.Query("provider"),
		AuthIndex: c.Query("auth_index"),
		Stage:     c.Query("stage"),
		Code:      c.Query("code"),
		Method:    c.Query("method"),
		Path:      c.Query("path"),
	}
	if rawLevel := strings.TrimSpace(c.Query("level")); rawLevel != "" {
		filter.Levels = make(map[string]struct{})
		for _, level := range strings.Split(rawLevel, ",") {
			level = strings.ToLower(strings.TrimSpace(level))
			switch level {
			case "panic", "fatal", "error", "warn", "warning", "info", "debug", "trace":
				if level == "warning" {
					level = "warn"
				}
				filter.Levels[level] = struct{}{}
			default:
				return logging.LiveLogFilter{}, 0, fmt.Errorf("invalid level %q", level)
			}
		}
	}
	if rawStatus := strings.TrimSpace(c.Query("status")); rawStatus != "" {
		status, errStatus := strconv.Atoi(rawStatus)
		if errStatus != nil || status < 100 || status > 599 {
			return logging.LiveLogFilter{}, 0, errors.New("invalid status")
		}
		filter.Status = status
	}
	if rawHideManagement := strings.TrimSpace(c.Query("hide_management")); rawHideManagement != "" {
		hideManagement, errBool := strconv.ParseBool(rawHideManagement)
		if errBool != nil {
			return logging.LiveLogFilter{}, 0, errors.New("invalid hide_management")
		}
		filter.HideManagement = hideManagement
	}
	rawCursor := strings.TrimSpace(c.Query("cursor"))
	if rawCursor == "" {
		rawCursor = strings.TrimSpace(c.GetHeader("Last-Event-ID"))
	}
	var cursor uint64
	if rawCursor != "" {
		parsed, errCursor := strconv.ParseUint(rawCursor, 10, 64)
		if errCursor != nil {
			return logging.LiveLogFilter{}, 0, errors.New("invalid cursor")
		}
		cursor = parsed
	}
	return filter, cursor, nil
}

func writeLiveLogFrame(c *gin.Context, frame logging.LiveLogFrame) error {
	eventType := "log"
	var cursor uint64
	var payload any
	if frame.Event != nil {
		cursor = frame.Event.Cursor
		payload = frame.Event
	} else if frame.Gap != nil {
		eventType = "gap"
		cursor = frame.Gap.To
		payload = frame.Gap
	} else {
		return nil
	}
	encoded, errMarshal := json.Marshal(payload)
	if errMarshal != nil {
		return errMarshal
	}
	if cursor > 0 {
		if _, errWrite := fmt.Fprintf(c.Writer, "id: %d\n", cursor); errWrite != nil {
			return errWrite
		}
	}
	if _, errWrite := fmt.Fprintf(c.Writer, "event: %s\ndata: %s\n\n", eventType, encoded); errWrite != nil {
		return errWrite
	}
	return nil
}

// DeleteLogs removes all rotated log files and truncates the active log.
func (h *Handler) DeleteLogs(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler unavailable"})
		return
	}
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	if !cfg.LoggingToFile {
		c.JSON(http.StatusBadRequest, gin.H{"error": "logging to file disabled"})
		return
	}

	dir := h.logDirectory()
	if strings.TrimSpace(dir) == "" {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "log directory not configured"})
		return
	}

	c.Header("Cache-Control", "no-store")
	removed, err := logging.ClearMainLogs(c.Request.Context(), dir)
	if err != nil {
		if os.IsNotExist(err) {
			c.JSON(http.StatusNotFound, gin.H{"error": "log directory not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to clear main log history"})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "Logs cleared successfully",
		"removed": removed,
	})
}

func (h *Handler) logDirectory() string {
	if h == nil {
		return ""
	}
	h.mu.Lock()
	logDir := h.logDir
	h.mu.Unlock()
	if logDir != "" {
		return logDir
	}
	return logging.ResolveLogDirectory(h.currentConfig())
}

func parseCutoff(raw string) int64 {
	value := strings.TrimSpace(raw)
	if value == "" {
		return 0
	}
	ts, err := strconv.ParseInt(value, 10, 64)
	if err != nil || ts <= 0 {
		return 0
	}
	return ts
}

func parseLimit(raw string) (int, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return 0, nil
	}
	limit, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("must be a positive integer")
	}
	if limit <= 0 {
		return 0, fmt.Errorf("must be greater than zero")
	}
	return limit, nil
}

func parseTimestamp(line string) int64 {
	if strings.HasPrefix(line, "[") {
		line = line[1:]
	}
	if len(line) < 19 {
		return 0
	}
	candidate := line[:19]
	t, err := time.ParseInLocation("2006-01-02 15:04:05", candidate, time.Local)
	if err != nil {
		return 0
	}
	return t.Unix()
}
