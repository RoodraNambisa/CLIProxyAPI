package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

var errRemoteConfigChanged = errors.New("remote configuration changed since synchronization")

// A version is one complete remote response, including its inactive documents.
// PostgreSQL compares exact bytes. Object storage compares the response ETag.
type remoteConfigVersion struct {
	data []byte
	etag string
}

type configBackend interface {
	readConfigVersion(context.Context) (*remoteConfigVersion, error)
	writeConfigVersion(context.Context, *remoteConfigVersion, []byte) (*remoteConfigVersion, error)
}

// Serialize config operations independently of authentication traffic. Never
// hold the config package's file lock across database or object-store I/O.
type configMirror struct {
	mu   sync.Mutex
	base *remoteConfigVersion
	// A dropped acknowledgement does not authorize another unconditional
	// write. Reconcile the candidate against the next complete remote read.
	pending      string
	pendingLocal string
}

func (m *configMirror) persist(ctx context.Context, path string, backend configBackend) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	source, err := config.ReadConfigForPersistence(ctx, path)
	if errors.Is(err, os.ErrNotExist) || err == nil && len(bytes.TrimSpace(source)) == 0 {
		// An editor may truncate or unlink before installing a replacement.
		// A watcher notification alone does not authorize remote deletion.
		return nil
	}
	if err != nil {
		return err
	}
	if m.pending != "" {
		current, errRead := backend.readConfigVersion(ctx)
		if errRead != nil {
			return errRead
		}
		switch {
		case current != nil && config.SourceETag(current.data) == m.pending:
			// The bytes we attempted to publish have been independently
			// confirmed, including any inactive YAML documents.
			m.base = current
			sameSource := config.SourceETag(source) == m.pendingLocal
			m.pending, m.pendingLocal = "", ""
			if sameSource && !bytes.Equal(current.data, source) {
				return installConfigMirror(path, source, current.data)
			}
		case m.base == nil && current == nil, m.base != nil && current != nil && m.base.etag == current.etag && bytes.Equal(m.base.data, current.data):
			// The last upload did not take effect. Reuse the original condition.
			m.pending, m.pendingLocal = "", ""
		default:
			return errRemoteConfigChanged
		}
	}
	if m.base != nil && bytes.Equal(m.base.data, source) {
		return nil
	}
	data, err := config.PrepareConfigUpload(source)
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	written, err := backend.writeConfigVersion(ctx, m.base, data)
	if err != nil {
		if !errors.Is(err, errRemoteConfigChanged) {
			m.pending = config.SourceETag(data)
			m.pendingLocal = config.SourceETag(source)
		}
		return err
	}
	m.base = written
	if !bytes.Equal(data, source) {
		return installConfigMirror(path, source, data)
	}
	return nil
}

// Bootstrap only seeds an absent remote. A concurrent seed winner is read and
// validated again. No speculative template is installed over the local file.
func (m *configMirror) sync(ctx context.Context, path, example string, backend configBackend) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	local, err := config.ReadConfigFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for range 3 {
		remote, errRead := backend.readConfigVersion(ctx)
		if errRead != nil {
			return errRead
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		var data []byte
		if remote != nil {
			data = remote.data
			if err = config.ValidateConfigMirror(data); err != nil {
				return err
			}
		} else {
			data = local
			if data == nil && example != "" {
				data, err = config.ReadConfigFile(example)
				if err != nil {
					return fmt.Errorf("read configuration template: %w", err)
				}
			}
			if len(bytes.TrimSpace(data)) != 0 {
				data, err = config.PrepareConfigUpload(data)
				if err != nil {
					return err
				}
				remote, err = backend.writeConfigVersion(ctx, nil, data)
				if errors.Is(err, errRemoteConfigChanged) {
					continue
				}
				if err != nil {
					return err
				}
			}
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		if err = installConfigMirror(path, local, data); err != nil {
			return err
		}
		m.base = remote
		m.pending, m.pendingLocal = "", ""
		return nil
	}
	return errRemoteConfigChanged
}

func installConfigMirror(path string, local, data []byte) error {
	if data == nil {
		data = []byte{}
	}
	if local == nil {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return err
		}
	}
	if err := config.WriteConfigFileFromSnapshot(path, local, data); err != nil {
		if errors.Is(err, config.ErrConfigSourceChanged) {
			if now, errRead := config.ReadConfigFile(path); errRead == nil && bytes.Equal(now, data) {
				return nil
			}
		}
		return err
	}
	return nil
}
