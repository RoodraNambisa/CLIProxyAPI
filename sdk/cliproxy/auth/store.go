package auth

import (
	"context"
	"errors"
	"strings"
	"weak"
)

// ErrRefreshPersistenceSuperseded reports that a newer legal generation for
// the same credential replaced a queued refresh before durable commit.
var ErrRefreshPersistenceSuperseded = errors.New("refresh persistence generation superseded")

// DeleteOutcome describes the durable result of a delete operation that
// returned an error after touching an external store.
type DeleteOutcome uint8

const (
	DeleteOutcomeUncertain DeleteOutcome = iota
	DeleteOutcomeCommitted
	DeleteOutcomeRolledBack
)

// DeleteOutcomeError preserves the original error while telling the runtime
// whether the credential is durably deleted, durably retained, or unknown.
type DeleteOutcomeError struct {
	Outcome DeleteOutcome
	Err     error
}

func (e *DeleteOutcomeError) Error() string {
	if e == nil || e.Err == nil {
		return "auth delete outcome error"
	}
	return e.Err.Error()
}

func (e *DeleteOutcomeError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// NewDeleteOutcomeError attaches a durable delete outcome to err.
func NewDeleteOutcomeError(outcome DeleteOutcome, err error) error {
	if err == nil {
		return nil
	}
	return &DeleteOutcomeError{Outcome: outcome, Err: err}
}

// DeleteOutcomeFromError returns the durable delete outcome carried by err.
func DeleteOutcomeFromError(err error) (DeleteOutcome, bool) {
	var outcomeErr *DeleteOutcomeError
	if !errors.As(err, &outcomeErr) || outcomeErr == nil {
		return DeleteOutcomeUncertain, false
	}
	return outcomeErr.Outcome, true
}

// SaveOutcome describes the durable result of a save operation that returned
// an error after touching local or external storage.
type SaveOutcome uint8

const (
	SaveOutcomeUncertain SaveOutcome = iota
	SaveOutcomeCommitted
	SaveOutcomeRolledBack
)

// SaveOutcomeError preserves the original error while telling the runtime
// whether the credential is durably saved, durably rolled back, or unknown.
type SaveOutcomeError struct {
	Outcome SaveOutcome
	Err     error
}

func (e *SaveOutcomeError) Error() string {
	if e == nil || e.Err == nil {
		return "auth save outcome error"
	}
	return e.Err.Error()
}

func (e *SaveOutcomeError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// NewSaveOutcomeError attaches a durable save outcome to err.
func NewSaveOutcomeError(outcome SaveOutcome, err error) error {
	if err == nil {
		return nil
	}
	return &SaveOutcomeError{Outcome: outcome, Err: err}
}

// SaveOutcomeFromError returns the durable save outcome carried by err.
func SaveOutcomeFromError(err error) (SaveOutcome, bool) {
	var outcomeErr *SaveOutcomeError
	if !errors.As(err, &outcomeErr) || outcomeErr == nil {
		return SaveOutcomeUncertain, false
	}
	return outcomeErr.Outcome, true
}

// credentialStorage binds persistence to one installation of a store.
// Manager.mu publishes the tuple under the exclusive write barrier. Blocking
// provider work observes the lifetime without holding either lock.
type credentialStorage struct {
	backend  Store
	revision uint64
	lifetime context.Context
	retire   context.CancelFunc
}

func newCredentialStorage(backend Store, revision uint64) credentialStorage {
	ctx, cancel := context.WithCancel(context.Background())
	return credentialStorage{backend: backend, revision: revision, lifetime: ctx, retire: cancel}
}

// CredentialStoreLifetime returns a cancellation signal and the corresponding
// store revision from one snapshot. SetStore ends the previous lifetime even
// when reinstalling the same backend. Derived work also needs its own caller
// cancellation. For writes, use WithCredentialStoreRevision to close the race
// between checking cancellation and acquiring the mutation barrier.
func (m *Manager) CredentialStoreLifetime() (context.Context, uint64) {
	if m == nil {
		return context.Background(), 0
	}
	lifetime, revision, _ := m.CredentialStoreLifetimeFor(nil)
	return lifetime, revision
}

// CredentialStoreLifetimeFor verifies a caller's original store before
// starting independent work. The lifetime is owned by the storage generation,
// not by the request. Carry the revision into conditional writes as well.
func (m *Manager) CredentialStoreLifetimeFor(ctx context.Context) (context.Context, uint64, error) {
	if m == nil {
		return nil, 0, ErrCredentialStoreChanged
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.checkStoreCondition(ctx); err != nil {
		return nil, 0, err
	}
	lifetime := m.storage.lifetime
	if lifetime == nil {
		lifetime = context.Background()
	}
	return lifetime, m.storage.revision, nil
}

// CredentialStoreSnapshot pairs an injected backend with its current generation.
// Management adapters can check for a store replacement after running a hook.
// It does not acquire a mutation lock or transfer ownership of the backend.
func (m *Manager) CredentialStoreSnapshot() (Store, uint64) {
	if m == nil {
		return nil, 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.storage.backend, m.storage.revision
}

// Store abstracts persistence of Auth state across restarts.
type Store interface {
	// List returns all auth records stored in the backend.
	List(ctx context.Context) ([]*Auth, error)
	// Save persists the provided auth record, replacing any existing one with same ID.
	Save(ctx context.Context, auth *Auth) (string, error)
	// Delete removes the auth record identified by id.
	Delete(ctx context.Context, id string) error
}

// SaveRollbackStore can compensate a single successful Save or SaveIfAbsent
// if the subsequent fill-order write fails. The manager passes the returned
// context only to that save. Rollback must reject a later external write.
// The checkpoint is released when the manager discards the returned values.
type SaveRollbackStore interface {
	WithSaveRollback(context.Context) (context.Context, func(context.Context) error)
}

// StoreLoadReport summarizes a standard store scan without exposing record
// identifiers or storage locations.
type StoreLoadReport struct {
	Scanned int64
	Loaded  int64
	Skipped int64
}

// LoadReportingStore optionally reports partial record failures during List.
// Manager remains compatible with third-party Store implementations that only
// provide List.
type LoadReportingStore interface {
	ListWithReport(ctx context.Context) ([]*Auth, StoreLoadReport, error)
}

// RefreshPersistenceConcurrencyStore declares how many refresh writes the
// backing store can execute concurrently. Stores that omit this capability do
// not use the refresh persistence coordinator.
type RefreshPersistenceConcurrencyStore interface {
	RefreshPersistenceConcurrency() int
}

// RefreshPersistenceAdmissionStore separates bounded refresh lifecycle work
// from the number of backing-store transactions. A batch-capable store can
// admit several token exchanges while still serializing one durable push.
type RefreshPersistenceAdmissionStore interface {
	RefreshPersistenceAdmissionConcurrency() int
}

// RefreshPersistencePriority orders durable credential recovery ahead of
// maintenance refreshes when the backing store is saturated.
type RefreshPersistencePriority uint8

const (
	RefreshPersistencePriorityMaintenance RefreshPersistencePriority = iota
	RefreshPersistencePriorityImport
	RefreshPersistencePrioritySession
)

// RefreshPersistenceBatchInfo identifies one refresh mutation to stores that
// can safely combine multiple source-conditional saves into one transaction.
type RefreshPersistenceBatchInfo struct {
	AuthID     string
	Generation uint64
	Priority   RefreshPersistencePriority
}

type refreshPersistenceBatchContextKey struct{}

// WithRefreshPersistenceBatchInfo marks a Save as a refresh-only mutation.
// Ordinary Save, Delete, and watcher persistence calls remain unchanged.
func WithRefreshPersistenceBatchInfo(ctx context.Context, info RefreshPersistenceBatchInfo) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	info.AuthID = strings.TrimSpace(info.AuthID)
	return context.WithValue(ctx, refreshPersistenceBatchContextKey{}, info)
}

// RefreshPersistenceBatchInfoFromContext returns refresh batching metadata.
func RefreshPersistenceBatchInfoFromContext(ctx context.Context) (RefreshPersistenceBatchInfo, bool) {
	if ctx == nil {
		return RefreshPersistenceBatchInfo{}, false
	}
	info, ok := ctx.Value(refreshPersistenceBatchContextKey{}).(RefreshPersistenceBatchInfo)
	info.AuthID = strings.TrimSpace(info.AuthID)
	return info, ok && info.AuthID != "" && info.Generation != 0
}

// RefreshPersistenceStoreMetricsSnapshot reports store-side batching without
// exposing credential identifiers or payload data.
type RefreshPersistenceStoreMetricsSnapshot struct {
	Batches           uint64 `json:"batches"`
	BatchItems        uint64 `json:"batch_items"`
	Coalesced         uint64 `json:"coalesced"`
	Pushes            uint64 `json:"pushes"`
	PushDurationNanos uint64 `json:"push_duration_nanos"`
	OldestWaitNanos   int64  `json:"oldest_wait_nanos"`
}

// RefreshPersistenceMetricsStore exposes optional store-side batch metrics.
type RefreshPersistenceMetricsStore interface {
	RefreshPersistenceStoreMetrics() RefreshPersistenceStoreMetricsSnapshot
}

// ConditionalCreateStore atomically persists a record only when its ID is
// absent. Errors after a write may have reached durable storage should carry a
// SaveOutcomeError.
type ConditionalCreateStore interface {
	SaveIfAbsent(ctx context.Context, auth *Auth) (string, error)
}

type sourceHashSavePreconditionContextKey struct{}

// WithSourceHashSavePrecondition requires capable stores to replace an auth
// only when its current persisted generation matches expectedSourceHash.
func WithSourceHashSavePrecondition(ctx context.Context, expectedSourceHash string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, sourceHashSavePreconditionContextKey{}, strings.TrimSpace(expectedSourceHash))
}

// SourceHashSavePrecondition returns the source generation required by ctx.
func SourceHashSavePrecondition(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	expectedSourceHash, _ := ctx.Value(sourceHashSavePreconditionContextKey{}).(string)
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	return expectedSourceHash, expectedSourceHash != ""
}

// SourceConditionalSaveStore atomically replaces a record only when its
// current source generation matches expectedSourceHash. Implementations must
// also honor WithSourceHashSavePrecondition when Save is called by Manager.
type SourceConditionalSaveStore interface {
	SaveIfSourceHashMatches(ctx context.Context, auth *Auth, expectedSourceHash string) (string, error)
}

// SourceConditionalDeleteStore atomically deletes a record only when its
// current source generation matches expectedSourceHash. The expected value is
// the hash of the exact source bytes; stores that normalize JSON should compare
// it with SourceHashMatchesBytes. Implementations must return a rolled-back
// delete outcome when the generation no longer matches.
type SourceConditionalDeleteStore interface {
	DeleteIfSourceHashMatches(ctx context.Context, id, expectedSourceHash string) error
}

// ErrCredentialStoreChanged indicates that a conditional write belongs to a
// different manager or an earlier store, even when the store pointer matches.
var ErrCredentialStoreChanged = errors.New("credential store changed")

type credentialStoreKey struct{}
type credentialStoreCondition struct {
	manager  weak.Pointer[Manager]
	revision uint64
}

// WithCredentialStoreRevision binds a pending mutation to the revision from
// CredentialStoreSnapshot. The check runs under the mutation barrier, after
// waiting for concurrent writes. Ordinary SDK writes remain unconditional.
func (m *Manager) WithCredentialStoreRevision(ctx context.Context, revision uint64) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, credentialStoreKey{}, credentialStoreCondition{weak.Make(m), revision})
}

func (m *Manager) checkStoreCondition(ctx context.Context) error {
	if ctx != nil {
		if condition, ok := ctx.Value(credentialStoreKey{}).(credentialStoreCondition); ok && (condition.manager.Value() != m || condition.revision != m.storage.revision) {
			return ErrCredentialStoreChanged
		}
	}
	return nil
}
