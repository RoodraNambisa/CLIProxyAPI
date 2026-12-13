package codex

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"time"
)

// RefreshJournal atomically records a claim before sending a grant. A claim
// never expires. Only its owner may complete it, or release it after proving
// that the grant was not sent. Read returns nil only for an absent claim.
type RefreshJournal interface {
	RefreshClaim(context.Context, string) (bool, error)
	RefreshRead(context.Context, string) ([]byte, error)
	RefreshComplete(context.Context, string, []byte) error
	RefreshRelease(context.Context, string) error
}

const (
	PendingRefreshReceipt  = `{"stage":"pending"}`
	MaxRefreshReceiptBytes = 2 << 20
	maxRefreshChain        = 1024
)

type refreshJournalContextKey struct{}

// WithRefreshJournal binds an exchange to the credential's authoritative store.
func WithRefreshJournal(ctx context.Context, journal RefreshJournal) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, refreshJournalContextKey{}, journal)
}

// RefreshJournalFromContext returns an explicit binding, if present.
func RefreshJournalFromContext(ctx context.Context) RefreshJournal {
	if ctx == nil {
		return nil
	}
	journal, _ := ctx.Value(refreshJournalContextKey{}).(RefreshJournal)
	return journal
}

// SetRefreshJournal configures a direct SDK client before its first use.
func (o *CodexAuth) SetRefreshJournal(journal RefreshJournal) { o.refreshJournal = journal }

func refreshGrantKey(clientID, grant string) string {
	digest := sha256.Sum256([]byte(clientID + "\x00" + grant))
	return hex.EncodeToString(digest[:])
}

// ValidRefreshKey prevents arbitrary paths or references in store adapters.
func ValidRefreshKey(key string) bool {
	if len(key) != sha256.Size*2 {
		return false
	}
	for _, ch := range key {
		if !(ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'f') {
			return false
		}
	}
	return true
}

type refreshFlightKey struct {
	scope any
	key   string
}

type refreshFlight struct {
	done chan struct{}
	data *CodexTokenData
	err  error
}

var refreshFlights sync.Map

// Scope deduplication to the journal as well as the grant. Sharing results
// between independent stores would bypass durable recording in the second one.
func (o *CodexAuth) refreshOnce(ctx context.Context, grant string) (*CodexTokenData, error) {
	journal := RefreshJournalFromContext(ctx)
	if journal == nil {
		journal = o.refreshJournal
	}
	if journal == nil {
		journal = &processRefreshJournal
	}
	key := refreshGrantKey(ClientID, grant)
	var scope any = journal
	if scoped, ok := journal.(interface{ RefreshJournalScope() any }); ok {
		scope = scoped.RefreshJournalScope()
	}
	if scope == nil || !reflect.ValueOf(scope).Comparable() {
		// A custom journal with no comparable identity still arbitrates claims.
		scope = new(byte)
	}
	id := refreshFlightKey{scope: scope, key: key}
	flight := &refreshFlight{done: make(chan struct{}), err: &RefreshOutcomeUnknownError{Stage: "pending"}}
	if existing, loaded := refreshFlights.LoadOrStore(id, flight); loaded {
		flight = existing.(*refreshFlight)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-flight.done:
		}
	} else {
		defer refreshFlights.Delete(id)
		defer close(flight.done)
		refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), codexRefreshTimeout)
		defer cancel()
		flight.data, flight.err = o.journalRefresh(refreshCtx, journal, key, grant)
	}
	if flight.err != nil {
		// Exported error fields are caller-owned, just like token data.
		switch err := flight.err.(type) {
		case *RefreshOutcomeUnknownError:
			return nil, &RefreshOutcomeUnknownError{Stage: err.Stage}
		case *RefreshPreSendError:
			return nil, &RefreshPreSendError{Stage: err.Stage}
		case *RefreshRejectedError:
			return nil, &RefreshRejectedError{Code: err.Code, HTTPStatus: err.RejectionStatus()}
		}
		return nil, flight.err
	}
	// Never expose the shared result to a caller that may mutate it.
	data := *flight.data
	return &data, nil
}

func (o *CodexAuth) journalRefresh(ctx context.Context, journal RefreshJournal, key, grant string) (*CodexTokenData, error) {
	claimed, errClaim := journal.RefreshClaim(ctx, key)
	if errClaim != nil {
		if IsRefreshPreSendError(errClaim) && !claimed {
			return nil, &RefreshPreSendError{Stage: RefreshFailureStage(errClaim)}
		}
		return nil, &RefreshOutcomeUnknownError{Stage: "claim"}
	}
	if !claimed {
		return followRefreshReceipts(ctx, journal, grant, key)
	}

	var result *CodexTokenData
	var errRefresh error
	if ctx.Err() != nil {
		errRefresh = &RefreshPreSendError{Stage: "request-create"}
	} else {
		result, errRefresh = o.exchangeRefreshGrant(ctx, grant)
	}
	// The exchange deadline, caller cancellation and runtime retirement must
	// not discard an already-issued rotation.
	completeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), codexRefreshTimeout)
	defer cancel()
	if IsRefreshPreSendError(errRefresh) {
		if errRelease := journal.RefreshRelease(completeCtx, key); errRelease != nil {
			return nil, &RefreshOutcomeUnknownError{Stage: "claim-release"}
		}
		return nil, errRefresh
	}
	receipt, errEncode := encodeRefreshReceipt(grant, key, result, errRefresh)
	if errEncode != nil {
		return nil, &RefreshOutcomeUnknownError{Stage: "receipt-encode"}
	}
	if errComplete := journal.RefreshComplete(completeCtx, key, receipt); errComplete != nil {
		return nil, &RefreshOutcomeUnknownError{Stage: "receipt-write"}
	}
	if errRefresh != nil {
		return nil, errRefresh
	}
	return usableRefreshReceipt(result)
}

type refreshReceipt struct {
	Stage      string `json:"stage,omitempty"`
	Rejected   string `json:"rejected,omitempty"`
	HTTPStatus int    `json:"http_status,omitempty"`
	Sealed     []byte `json:"sealed_v1,omitempty"`
}

// Derive a separate key per high-entropy grant. The public lookup digest
// cannot decrypt a receipt. Binding the digest as associated data prevents
// copying a receipt between grants. No separate key file is needed.
func refreshReceiptCipher(grant string) (cipher.AEAD, error) {
	key := sha256.Sum256([]byte("codex-refresh-receipt-v1\x00" + ClientID + "\x00" + grant))
	block, errCipher := aes.NewCipher(key[:])
	if errCipher != nil {
		return nil, errCipher
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func encodeRefreshReceipt(grant, key string, result *CodexTokenData, errRefresh error) ([]byte, error) {
	var receipt refreshReceipt
	var rejected *RefreshRejectedError
	switch {
	case errors.As(errRefresh, &rejected):
		receipt.Rejected = rejected.ExecutionResultErrorCode()
		receipt.HTTPStatus = rejected.RejectionStatus()
	case errRefresh != nil:
		receipt.Stage = safeRefreshStage(RefreshFailureStage(errRefresh))
	default:
		raw, errJSON := json.Marshal(result)
		if errJSON != nil {
			return nil, errJSON
		}
		aead, errCipher := refreshReceiptCipher(grant)
		if errCipher != nil {
			return nil, errCipher
		}
		receipt.Sealed = aead.Seal(nil, nil, raw, []byte(key))
	}
	data, errJSON := json.Marshal(receipt)
	if len(data) > MaxRefreshReceiptBytes {
		return nil, errors.New("refresh receipt too large")
	}
	return data, errJSON
}

func decodeRefreshReceipt(grant, key string, raw []byte) (*CodexTokenData, error) {
	invalid := &RefreshOutcomeUnknownError{Stage: "receipt-decode"}
	var receipt refreshReceipt
	if len(raw) > MaxRefreshReceiptBytes || json.Unmarshal(raw, &receipt) != nil {
		return nil, invalid
	}
	if receipt.Stage != "" {
		return nil, &RefreshOutcomeUnknownError{Stage: safeRefreshStage(receipt.Stage)}
	}
	if receipt.Rejected != "" {
		if code := refreshRejectionCode(receipt.Rejected); code != "" && len(receipt.Sealed) == 0 {
			return nil, &RefreshRejectedError{Code: code, HTTPStatus: receipt.HTTPStatus}
		}
		return nil, invalid
	}
	aead, errCipher := refreshReceiptCipher(grant)
	if errCipher != nil {
		return nil, invalid
	}
	value, errOpen := aead.Open(nil, nil, receipt.Sealed, []byte(key))
	var result CodexTokenData
	if errOpen != nil || json.Unmarshal(value, &result) != nil ||
		!validRefreshTokenField(result.AccessToken) || !validRefreshTokenField(result.RefreshToken) {
		return nil, invalid
	}
	return &result, nil
}

// ReadRefreshReceipt reconciles a previously pending rotation without claiming,
// releasing or resubmitting the grant. A missing claim is not proof of safety:
// the caller previously saw a pending receipt and cannot infer who removed it.
func ReadRefreshReceipt(ctx context.Context, journal RefreshJournal, grant string) (*CodexTokenData, error) {
	if journal == nil || grant == "" {
		return nil, &RefreshOutcomeUnknownError{Stage: "receipt-read"}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result, err := followRefreshReceipts(ctx, journal, grant, refreshGrantKey(ClientID, grant))
	if IsRefreshPreSendError(err) {
		return nil, &RefreshOutcomeUnknownError{Stage: "pending"}
	}
	return result, err
}

func followRefreshReceipts(ctx context.Context, journal RefreshJournal, grant, key string) (*CodexTokenData, error) {
	seen := make(map[string]struct{})
	var result *CodexTokenData
	for len(seen) < maxRefreshChain {
		if _, cycle := seen[key]; cycle {
			return nil, &RefreshOutcomeUnknownError{Stage: "receipt-cycle"}
		}
		seen[key] = struct{}{}
		raw, errRead := journal.RefreshRead(ctx, key)
		if errRead != nil {
			return nil, &RefreshOutcomeUnknownError{Stage: "receipt-read"}
		}
		if raw == nil {
			if result == nil {
				// The winning peer released a proven pre-send failure.
				return nil, &RefreshPreSendError{Stage: "claim-released"}
			}
			return usableRefreshReceipt(result)
		}
		var errDecode error
		result, errDecode = decodeRefreshReceipt(grant, key, raw)
		if errDecode != nil {
			return nil, errDecode
		}
		if result.RefreshToken == grant {
			return usableRefreshReceipt(result)
		}
		// An expired intermediate receipt can still lead to a current one.
		grant = result.RefreshToken
		key = refreshGrantKey(ClientID, grant)
	}
	return nil, &RefreshOutcomeUnknownError{Stage: "receipt-chain-limit"}
}

func usableRefreshReceipt(result *CodexTokenData) (*CodexTokenData, error) {
	expiry, errParse := time.Parse(time.RFC3339, result.Expire)
	if errParse != nil || !expiry.After(time.Now()) {
		return nil, &RefreshOutcomeUnknownError{Stage: "receipt-expired"}
	}
	return result, nil
}

// Only direct SDK clients without a credential directory or explicit store
// use process-local protection. Never fall back here after a storage failure.
var processRefreshJournal memoryRefreshJournal

type memoryRefreshJournal struct {
	mu       sync.Mutex
	receipts map[string][]byte
}

func (j *memoryRefreshJournal) RefreshClaim(_ context.Context, key string) (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.receipts == nil {
		j.receipts = make(map[string][]byte)
	}
	if _, ok := j.receipts[key]; ok {
		return false, nil
	}
	j.receipts[key] = []byte(PendingRefreshReceipt)
	return true, nil
}

func (j *memoryRefreshJournal) RefreshRead(_ context.Context, key string) ([]byte, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return append([]byte(nil), j.receipts[key]...), nil
}

func (j *memoryRefreshJournal) RefreshComplete(_ context.Context, key string, data []byte) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if string(j.receipts[key]) != PendingRefreshReceipt || len(data) == 0 {
		return errors.New("missing pending refresh claim or receipt")
	}
	j.receipts[key] = append([]byte(nil), data...)
	return nil
}

func (j *memoryRefreshJournal) RefreshRelease(_ context.Context, key string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if string(j.receipts[key]) != PendingRefreshReceipt {
		return errors.New("missing pending refresh claim")
	}
	delete(j.receipts, key)
	return nil
}

type refreshStoreContextKey struct{}

type refreshStoreBinding struct{ store any }

// WithRefreshStore snapshots the manager's store without doing I/O under its
// lock. sdk/auth resolves the opaque Store after the lock has been released,
// avoiding an import cycle between Codex and the core auth manager.
func WithRefreshStore(ctx context.Context, store any) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, refreshStoreContextKey{}, refreshStoreBinding{store: store})
}

// RefreshStoreFromContext returns the store selected for this refresh.
func RefreshStoreFromContext(ctx context.Context) any {
	store, _ := RefreshStoreBinding(ctx)
	return store
}

// RefreshStoreBinding also distinguishes an explicit in-memory manager from
// a direct executor that should use the globally registered store.
func RefreshStoreBinding(ctx context.Context) (any, bool) {
	if ctx == nil {
		return nil, false
	}
	binding, ok := ctx.Value(refreshStoreContextKey{}).(refreshStoreBinding)
	return binding.store, ok
}
