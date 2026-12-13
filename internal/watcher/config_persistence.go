package watcher

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	log "github.com/sirupsen/logrus"
)

// Keep only the latest accepted stream while a store operation is pending.
// A failed upload is not an applied-hash miss: the next identical save can
// retry synchronization without touching the runtime or its credentials.
type configPersistenceQueue struct {
	mu               sync.Mutex
	running, pending bool
	latest, failed   string
}

func (w *Watcher) persistInitialConfigMigration() {
	if w.storePersister == nil {
		return
	}
	w.clientsMutex.RLock()
	tag := w.config.MigratedSourceETag()
	w.clientsMutex.RUnlock()
	if tag == "" {
		return
	}
	// Startup migration precedes fsnotify registration. A replayed event
	// already has its own notification and must not be published twice.
	diskTag, err := config.FileSourceETag(w.configPath)
	if errors.Is(err, config.ErrConfigFileBusy) || errors.Is(err, config.ErrConfigSourceChanged) {
		w.scheduleConfigCheck(true)
		return
	}
	if err != nil || diskTag != tag {
		return
	}
	w.clientsMutex.Lock()
	defer w.clientsMutex.Unlock()
	if w.lastConfigHash == "" && w.config.MigratedSourceETag() == tag {
		w.lastConfigHash = strings.Trim(tag, "\"")
		w.persistConfigAsync(tag)
	}
}

func (w *Watcher) persistConfigAsync(appliedTag ...string) {
	tag := ""
	if len(appliedTag) > 0 {
		tag = appliedTag[0]
	}
	w.queueConfigPersistence(tag, false)
}

func (w *Watcher) queueConfigPersistence(tag string, retry bool) {
	if w == nil || w.storePersister == nil || w.stopped.Load() {
		return
	}
	q := &w.configPersistence
	q.mu.Lock()
	defer q.mu.Unlock()
	if retry && q.failed != tag && !(q.running && q.latest == tag) {
		return
	}
	q.latest = tag
	if q.running {
		q.pending = true
		return
	}
	q.running = true
	q.failed = ""
	go q.persist(w.storePersister, tag)
}

func (q *configPersistenceQueue) persist(store storePersister, tag string) {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if tag != "" {
			ctx = config.WithConfigSourceETag(ctx, tag)
		}
		err := store.PersistConfig(ctx)
		cancel()
		if err != nil {
			log.Warn("configuration synchronization failed; the next save can retry")
		}
		q.mu.Lock()
		again := q.pending && (q.latest != tag || err != nil)
		q.pending = false
		if !again {
			q.running = false
			if err != nil {
				q.failed = tag
			}
			q.mu.Unlock()
			return
		}
		tag = q.latest
		q.mu.Unlock()
	}
}
