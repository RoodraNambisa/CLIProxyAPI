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

var (
	errRemoteConfigChanged  = errors.New("remote configuration changed since synchronization")
	errConfigUploadRejected = errors.New("configuration upload rejected")
	errConfigUnconfirmed    = errors.New("previous configuration upload is not yet confirmed")
)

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
	// Several timed-out writes may still be racing the same precondition.
	// Store only digests, never an additional copy of a plaintext source.
	pending pendingConfigUploads
}

const maxPendingConfigUploads = 16

type configUploadDigest struct {
	Upload string `json:"upload"`
	Source string `json:"source"`
}

type pendingConfigUploads []configUploadDigest

func (pending pendingConfigUploads) remember(source, data []byte) pendingConfigUploads {
	d := configUploadDigest{config.SourceETag(data), config.SourceETag(source)}
	for _, known := range pending {
		if d == known {
			return pending
		}
	}
	// A forgotten candidate can only cause a conflict, never an overwrite.
	if len(pending) == maxPendingConfigUploads {
		pending = pending[1:]
	}
	return append(pending, d)
}

func (pending pendingConfigUploads) sourceFor(tag string) string {
	for _, d := range pending {
		if tag == d.Upload {
			return d.Source
		}
	}
	return ""
}

func sameRemoteConfig(a, b *remoteConfigVersion) bool {
	return a == b || a != nil && b != nil && a.etag == b.etag && bytes.Equal(a.data, b.data)
}

// A GET can finish before an earlier PUT commits. Seeing the old base
// permits another conditional write but does not settle that earlier PUT.
func (m *configMirror) reconcile(ctx context.Context, path string, source []byte, backend configBackend) (bool, error) {
	current, err := backend.readConfigVersion(ctx)
	if err != nil {
		return false, err
	}
	if err = ctx.Err(); err != nil {
		return false, err
	}
	if sameRemoteConfig(current, m.base) {
		return false, nil
	}
	if current != nil {
		if original := m.pending.sourceFor(config.SourceETag(current.data)); original != "" {
			normalize := config.SourceETag(source) == original && !bytes.Equal(source, current.data)
			if normalize {
				if err = installConfigMirror(path, source, current.data); err != nil {
					return false, err
				}
			}
			m.base, m.pending = current, nil
			return normalize, nil
		}
	}
	return false, errRemoteConfigChanged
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
	var data []byte
	for attempt := 0; ; attempt++ {
		if len(m.pending) != 0 {
			done, errRead := m.reconcile(ctx, path, source, backend)
			if done || errRead != nil {
				return errRead
			}
			if attempt > 0 && len(m.pending) != 0 {
				return errRemoteConfigChanged
			}
			latest, errLocal := config.ReadConfigForPersistence(ctx, path)
			if errLocal != nil {
				return errLocal
			}
			if !bytes.Equal(source, latest) {
				return config.ErrConfigSourceChanged
			}
		}
		if len(m.pending) == 0 && m.base != nil && bytes.Equal(m.base.data, source) {
			return nil
		}
		if data == nil {
			data, err = config.PrepareConfigUpload(source)
			if err != nil {
				return err
			}
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		written, errWrite := backend.writeConfigVersion(ctx, m.base, data)
		if errors.Is(errWrite, errRemoteConfigChanged) {
			// A late winner between GET and PUT can only be adopted after
			// another full read. Retry once and only for our own candidate.
			if attempt == 0 && len(m.pending) != 0 {
				continue
			}
			return errWrite
		}
		if errWrite != nil {
			if !errors.Is(errWrite, errConfigUploadRejected) {
				m.pending = m.pending.remember(source, data)
			}
			return errWrite
		}
		if len(m.pending) != 0 && sameRemoteConfig(written, m.base) {
			// Rewriting identical bytes may reuse the old ETag. It has not
			// invalidated the precondition of an in-flight write.
			return errConfigUnconfirmed
		}
		m.base, m.pending = written, nil
		if !bytes.Equal(data, source) {
			return installConfigMirror(path, source, data)
		}
		return nil
	}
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
		if len(m.pending) != 0 {
			// Rebootstrapping the same store cannot discard either a late
			// upload or the user's next local edit.
			if sameRemoteConfig(remote, m.base) {
				return errConfigUnconfirmed
			}
			if remote == nil {
				return errRemoteConfigChanged
			}
			source := m.pending.sourceFor(config.SourceETag(remote.data))
			if !bytes.Equal(local, remote.data) && (source == "" || config.SourceETag(local) != source) {
				return errRemoteConfigChanged
			}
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
		m.pending = nil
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
