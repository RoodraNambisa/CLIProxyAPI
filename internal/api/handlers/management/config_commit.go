package management

import (
	"context"
	"errors"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// One commit keeps the same runtime target for application and compensation.
// An adapter installed during a callback affects only the next transaction.
type configTransaction struct {
	store   *configurationStore
	apply   configApplier
	publish func(*config.Config)
}

type configApplier func(context.Context, *config.Config) (config.RuntimeApplyResult, error)

type configCommitResult struct {
	result config.RuntimeApplyResult
	tag    string
	err    error
}

var (
	errConfigRestored     = errors.New("previous configuration restored")
	errConfigCompensation = errors.New("configuration restoration incomplete")
	errConfigCallback     = errors.New("runtime configuration callback interrupted")
)

func (apply configApplier) invoke(ctx context.Context, candidate *config.Config) (result config.RuntimeApplyResult, err error) {
	// A host callback can panic after the file was written. Keep its value
	// private and follow the same compensation path as any other failure.
	defer func() {
		if recover() != nil {
			err = errConfigCallback
		}
	}()
	return apply(ctx, candidate)
}

func (r *configPoolRename) move(cfg *config.Config, from, to string) (err error) {
	defer func() {
		if recover() != nil {
			err = errConfigCallback
		}
	}()
	return r.update(cfg, from, to)
}

// The callback gets its own copy. Neither the editable draft nor the
// published snapshot may share mutable data with the runtime.
type configPublication struct {
	before, fallback    *config.Config
	published, editable *config.Config
	source, saved       []byte
	rename              *configPoolRename
}

// SetConfig may publish the candidate from inside the runtime callback.
// A different publication, including one that returned to the original
// bytes (A -> B -> A), must win over a late completion.
func (save configPublication) supersededBy(current *config.Config) bool {
	return current != save.before && (current == nil || current.SourceETag != save.published.SourceETag)
}

func (tx configTransaction) run(ctx context.Context, candidate *config.Config, save configPublication) configCommitResult {
	if save.supersededBy(tx.store.published.Load()) {
		current, _ := tx.store.diskConfigETag()
		return configCommitResult{tag: current, err: config.ErrConfigSourceChanged}
	}
	if rename := save.rename; rename != nil {
		if err := rename.move(candidate, rename.from, rename.to); err != nil {
			save.rename = nil
			return tx.rollback(ctx, save, err)
		}
		if save.supersededBy(tx.store.published.Load()) {
			current, _ := tx.store.diskConfigETag()
			return configCommitResult{tag: current, err: config.ErrConfigSourceChanged}
		}
	}
	result, err := tx.apply.invoke(ctx, candidate)
	if err != nil {
		return tx.rollback(ctx, save, err)
	}
	// An editor can replace the file while a runtime callback runs. Keep
	// the applied snapshot paired with its own tag until the watcher
	// publishes the replacement. Never re-label it with a later disk tag.
	current, err := tx.store.diskConfigETag()
	tx.store.mu.Lock()
	published := tx.store.published.Load()
	newer := save.supersededBy(published)
	// A callback can resolve local settings and publish the same source
	// version itself. Preserve that snapshot and its private editable copy.
	if published == save.before {
		if save.fallback != nil && tx.store.draft != nil {
			*tx.store.draft = *save.editable
		} else {
			tx.store.draft = save.editable
		}
		tx.publish(save.published)
	}
	tx.store.mu.Unlock()
	if err != nil {
		return configCommitResult{err: err}
	}
	if newer || current != save.published.SourceETag {
		return configCommitResult{tag: current, err: config.ErrConfigSourceChanged}
	}
	return configCommitResult{tag: current, result: result}
}

// Typed saves retain the exact saved tag instead of a second copy of the
// stream. Only reconstruct their rollback precondition on the failure path.
func (store *configurationStore) restoreConfigSource(save configPublication) error {
	saved := save.saved
	if saved == nil {
		var err error
		saved, err = config.ReadConfigFile(store.path)
		if err != nil {
			return err
		}
		if configETag(saved) != save.published.SourceETag {
			return config.ErrConfigSourceChanged
		}
	}
	return config.WriteConfigFileFromSnapshot(store.path, saved, save.source)
}

func (tx configTransaction) rollback(ctx context.Context, save configPublication, cause error) configCommitResult {
	// Never take a freshly read replacement as the basis for undoing our
	// own write. Recheck ownership around each unlocked callback.
	previous := save.before
	if previous == nil {
		previous = save.fallback
	}
	var errFile, errRuntime, errRename error
	incomplete := errors.Is(cause, config.ErrRuntimeRollbackIncomplete)
	current := tx.store.published.Load()
	replaced := save.supersededBy(current)
	restoredByRuntime := replaced && current != nil && previous != nil && current.SourceETag == previous.SourceETag
	superseded := replaced && !restoredByRuntime
	if !superseded {
		// The runtime may have restored its original publication itself.
		// Only undo our exact bytes and never invoke that callback again.
		errFile = tx.store.restoreConfigSource(save)
	}
	// An applier that explicitly reported failed compensation has already
	// attempted it. Do not immediately dispatch the same work again.
	if !replaced && previous != nil && (!incomplete || save.rename != nil) {
		var restored *config.Config
		restored, errRuntime = config.Clone(previous)
		if errRuntime == nil && !save.supersededBy(tx.store.published.Load()) {
			if rename := save.rename; rename != nil {
				errRename = rename.move(restored, rename.to, rename.from)
			}
			if !incomplete && !save.supersededBy(tx.store.published.Load()) {
				_, errRuntime = tx.apply.invoke(context.WithoutCancel(ctx), restored)
			}
		}
	}
	tx.store.mu.Lock()
	if !save.supersededBy(tx.store.published.Load()) {
		if draft, errClone := config.Clone(previous); errClone != nil {
			errRuntime = errors.Join(errRuntime, errClone)
		} else {
			if save.fallback != nil && tx.store.draft != nil && draft != nil {
				*tx.store.draft = *draft
			} else {
				tx.store.draft = draft
			}
			tx.publish(previous)
		}
	} else if current := tx.store.published.Load(); current == nil || previous == nil || current.SourceETag != previous.SourceETag {
		superseded = true
	}
	tx.store.mu.Unlock()
	currentTag, errVerify := tx.store.diskConfigETag()
	if errVerify != nil {
		currentTag = ""
	}
	originalTag := ""
	if save.source != nil {
		originalTag = configETag(save.source)
	}
	if incomplete || errFile != nil || errRuntime != nil || errRename != nil || superseded || errVerify != nil || currentTag != originalTag {
		return configCommitResult{tag: currentTag, err: errConfigCompensation}
	}
	return configCommitResult{tag: currentTag, err: errConfigRestored}
}
