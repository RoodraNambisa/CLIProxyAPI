package management

import (
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
)

type logReaderSlots struct {
	once          sync.Once
	main, preview chan struct{}
}

// The per-service limits are shared by all routes, including legacy downloads.
func (l *logResources) readerSlots() *logReaderSlots {
	slots := &l.readers
	slots.once.Do(func() {
		slots.main = make(chan struct{}, 4)
		slots.preview = make(chan struct{}, 4)
	})
	return slots
}

type logResources struct {
	readers  logReaderSlots
	liveLogs *logging.LiveLogBroker
	dir      atomic.Pointer[string]
	previews storedPreviewCache
	cursors  logCursorSigner
}

// LogEndpoints is limited to the published settings and the log reader.
// File operations take one configuration snapshot per request.
type LogEndpoints struct {
	*logResources
	currentConfig     func() *config.Config
	commercialAtStart *bool
}

func (h *Handler) Logs() *LogEndpoints {
	if h == nil {
		return nil
	}
	return &LogEndpoints{logResources: &h.logs, currentConfig: h.currentConfig, commercialAtStart: h.startupCommercialMode}
}

// SetLogDirectory updates the log root for subsequent requests.
func (h *Handler) SetLogDirectory(dir string) {
	if dir == "" {
		return
	}
	if !filepath.IsAbs(dir) {
		if abs, err := filepath.Abs(dir); err == nil {
			dir = abs
		}
	}
	h.logs.dir.Store(&dir)
}

func (l *logResources) directory(cfg *config.Config) string {
	if dir := l.dir.Load(); dir != nil {
		return *dir
	}
	return logging.ResolveLogDirectory(cfg)
}
