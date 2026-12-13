package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strings"
	"sync"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/client"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Refresh keys are SHA-256 digests. One byte selects a ref, another selects
// a subtree. Both pending and final values occupy the same immutable path.
const (
	gitRefreshNamespace = "refs/notes/cliproxy-refresh-v1/"
	// Bound contention even if another mirror continually advances a shard.
	gitRefreshMaxUpdates = 32
	gitRefreshTreeBytes  = 8 << 20
)

var (
	errGitRefreshHistory = errors.New("invalid git refresh history")
	errGitRefreshOwner   = errors.New("git refresh claim not owned")
	errGitRefreshWrite   = errors.New("git refresh update not confirmed")
)

type gitRefreshJournal struct {
	store   *GitTokenStore
	options []client.Option
	owners  sync.Map // key -> opaque pending blob, only after an acknowledged CAS
}

func (s *GitTokenStore) RefreshJournalFor(*cliproxyauth.Auth) (codex.RefreshJournal, error) {
	if s == nil || strings.TrimSpace(s.remote) == "" || !s.gitJournalOriginMatches() {
		return nil, &codex.RefreshPreSendError{Stage: "claim"}
	}
	return &gitRefreshJournal{store: s, options: s.gitClientOptions()}, nil
}

func (j *gitRefreshJournal) RefreshJournalScope() any { return j.store }

func (j *gitRefreshJournal) RefreshClaim(ctx context.Context, key string) (bool, error) {
	// The zero prefix distinguishes a private, per-attempt nonce from JSON.
	owner := make([]byte, 33)
	rand.Read(owner[1:])
	op := gitRefreshOperation{next: owner}
	if err := j.runGitRefresh(ctx, key, &op); err != nil {
		if !op.attempted && !errors.Is(err, errGitRefreshHistory) {
			return false, &codex.RefreshPreSendError{Stage: "claim"}
		}
		return false, errGitRefreshWrite
	}
	if op.applied {
		j.owners.Store(key, owner)
	}
	return op.applied, nil
}

func (j *gitRefreshJournal) RefreshRead(ctx context.Context, key string) ([]byte, error) {
	var op gitRefreshOperation
	if err := j.runGitRefresh(ctx, key, &op); err != nil {
		return nil, errors.New("git refresh read failed")
	}
	if gitRefreshPending(op.current) {
		return []byte(codex.PendingRefreshReceipt), nil
	}
	return op.current, nil
}

func (j *gitRefreshJournal) RefreshComplete(ctx context.Context, key string, data []byte) error {
	if !validGitRefreshReceipt(data) {
		// An attempted completion must never be followed by a release.
		j.owners.Delete(key)
		return errors.New("invalid git refresh receipt")
	}
	return j.finish(ctx, key, data)
}

func (j *gitRefreshJournal) RefreshRelease(ctx context.Context, key string) error {
	return j.finish(ctx, key, nil)
}

func (j *gitRefreshJournal) finish(ctx context.Context, key string, data []byte) error {
	owner, ok := j.owners.LoadAndDelete(key)
	if !ok {
		return errGitRefreshOwner
	}
	op := gitRefreshOperation{expected: owner.([]byte), next: data}
	if err := j.runGitRefresh(ctx, key, &op); err != nil || !op.applied {
		return errGitRefreshWrite
	}
	return nil
}

func gitRefreshPending(data []byte) bool { return len(data) == 33 && data[0] == 0 }

// The OAuth layer seals tokens before storage. Require its canonical envelope
// so a caller cannot accidentally commit a legacy plaintext receipt, an
// arbitrary diagnostic, duplicate fields or extra credentials to Git history.
func validGitRefreshReceipt(data []byte) bool {
	if len(data) == 0 || len(data) > codex.MaxRefreshReceiptBytes {
		return false
	}
	var v struct {
		Stage      string `json:"stage,omitempty"`
		Rejected   string `json:"rejected,omitempty"`
		HTTPStatus int    `json:"http_status,omitempty"`
		Sealed     []byte `json:"sealed_v1,omitempty"`
	}
	if json.Unmarshal(data, &v) != nil {
		return false
	}
	switch {
	case v.Stage != "":
		if v.Rejected != "" || v.HTTPStatus != 0 || len(v.Sealed) != 0 ||
			v.Stage != codex.RefreshFailureStage(&codex.RefreshOutcomeUnknownError{Stage: v.Stage}) {
			return false
		}
	case v.Rejected != "":
		rejected := &codex.RefreshRejectedError{Code: v.Rejected, HTTPStatus: v.HTTPStatus}
		if len(v.Sealed) != 0 || rejected.ExecutionResultErrorCode() != v.Rejected || rejected.RejectionStatus() != v.HTTPStatus {
			return false
		}
	default:
		if v.HTTPStatus != 0 || len(v.Sealed) <= 12+16 { // GCM nonce and tag
			return false
		}
	}
	canonical, err := json.Marshal(v)
	return err == nil && bytes.Equal(data, canonical)
}

// A nil expected value creates a claim, a nil next value releases it, and
// two nil values perform a read. A failed push never conveys ownership.
type gitRefreshOperation struct {
	expected, next, current []byte
	attempted, applied      bool
}

func (op *gitRefreshOperation) run(ctx context.Context, s *gitRefreshSession, key string) error {
	var previous plumbing.Hash
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		tip, err := s.loadTip(ctx)
		if err != nil {
			return err
		}
		entry, err := readGitRefreshEntry(s.objects, tip, key)
		if err != nil && s.local == nil && !tip.IsZero() {
			// A private cache can lose loose objects on a crash. Repair from
			// the same verified remote tip only, without resetting the pin.
			if current, errFetch := s.fetch(ctx, tip); errFetch != nil || current != tip {
				return errGitRefreshHistory
			}
			entry, err = readGitRefreshEntry(s.objects, tip, key)
		}
		if err != nil {
			return err
		}
		if err = s.remember(tip); err != nil {
			return err
		}
		op.current = entry.value
		if op.expected == nil {
			if op.next == nil || op.current != nil {
				return nil
			}
		} else if !bytes.Equal(op.current, op.expected) {
			// A lost receipt/release acknowledgement can be reconciled. A
			// successor's claim can never be released by the previous owner.
			if op.attempted && bytes.Equal(op.current, op.next) {
				op.applied = true
				return nil
			}
			return errGitRefreshOwner
		}
		// Rebase only when another writer actually advanced this shard.
		// Permission failures and ambiguous timeouts must not spin.
		if attempt >= gitRefreshMaxUpdates || (op.attempted && tip == previous) {
			return errGitRefreshWrite
		}
		change, err := entry.commit(s.objects, tip, key, op.next)
		if err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		op.attempted, previous = true, tip
		if err = s.publish(ctx, tip, change); err != nil {
			continue
		}
		if err = s.confirm(ctx, change.tip(), key, op.next); err != nil {
			return err
		}
		op.applied = true
		return nil
	}
}
