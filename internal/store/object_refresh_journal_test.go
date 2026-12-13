package store

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
)

type refreshBucket struct {
	t                                      *testing.T
	mu                                     sync.Mutex
	data                                   map[string]string
	ignoreCondition, loseClaim, loseDelete bool
	deletes                                int
}

func (b *refreshBucket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	const prefix = "/test-bucket/fixture/codex-refresh/"
	if !strings.HasPrefix(r.URL.Path, prefix) || r.URL.Query().Get("X-Amz-Signature") == "" {
		b.t.Error("unsigned request or wrong namespace")
		w.WriteHeader(400)
		return
	}
	key := strings.TrimPrefix(r.URL.Path, prefix)
	current, exists := b.data[key]
	switch r.Method {
	case http.MethodPut:
		if r.Header.Get("If-None-Match") != "*" || !strings.Contains(r.URL.Query().Get("X-Amz-SignedHeaders"), "if-none-match") {
			b.t.Error("unsigned create precondition")
		}
		if exists && !b.ignoreCondition {
			w.WriteHeader(412)
			return
		}
		raw, errRead := io.ReadAll(r.Body)
		if errRead != nil {
			b.t.Error(errRead)
			w.WriteHeader(400)
			return
		}
		b.data[key] = string(raw)
		if b.loseClaim && strings.HasSuffix(key, "/claim") {
			w.WriteHeader(503)
			return
		}
		w.Header().Set("ETag", fmt.Sprintf("%q", string(raw)))
		w.WriteHeader(200)
	case http.MethodHead, http.MethodGet:
		if !exists {
			w.WriteHeader(404)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, current)
		}
	case http.MethodDelete:
		b.deletes++
		if !exists || r.Header.Get("If-Match") != fmt.Sprintf("%q", current) {
			w.WriteHeader(412)
			return
		}
		delete(b.data, key)
		if b.loseDelete {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(204)
	default:
		b.t.Error("unexpected method")
		w.WriteHeader(405)
	}
}

func newObjectRefreshFixture(t *testing.T, bucket *refreshBucket) func() codex.RefreshJournal {
	t.Helper()
	bucket.t = t
	bucket.data = map[string]string{}
	server := httptest.NewServer(bucket)
	t.Cleanup(server.Close)
	return func() codex.RefreshJournal {
		store, errStore := NewObjectTokenStore(ObjectStoreConfig{
			Endpoint: strings.TrimPrefix(server.URL, "http://"), Bucket: "test-bucket", AccessKey: "test-access", SecretKey: "test-secret",
			Region: "us-east-1", PathStyle: true, Prefix: "fixture", LocalRoot: t.TempDir(),
		})
		if errStore != nil {
			t.Fatal(errStore)
		}
		journal, errJournal := store.RefreshJournalFor(nil)
		if errJournal != nil {
			t.Fatal(errJournal)
		}
		return journal
	}
}

func TestObjectRefreshJournalConcurrentStores(t *testing.T) {
	create := newObjectRefreshFixture(t, &refreshBucket{})
	key := strings.Repeat("b", 64)
	const workers = 8
	owners := make(chan codex.RefreshJournal, workers)
	var wg sync.WaitGroup
	for range workers {
		journal := create()
		wg.Go(func() {
			if claimed, errClaim := journal.RefreshClaim(t.Context(), key); errClaim != nil {
				t.Error(errClaim)
			} else if claimed {
				owners <- journal
			}
		})
	}
	wg.Wait()
	if len(owners) != 1 {
		t.Fatalf("owners=%d", len(owners))
	}
	owner := <-owners
	other := create()
	if data, errRead := other.RefreshRead(t.Context(), key); errRead != nil || string(data) != codex.PendingRefreshReceipt {
		t.Fatalf("pending: %v", errRead)
	}
	if other.RefreshRelease(t.Context(), key) == nil {
		t.Fatal("non-owner released claim")
	}
	if errRelease := owner.RefreshRelease(t.Context(), key); errRelease != nil {
		t.Fatal(errRelease)
	}
	if ok, errClaim := other.RefreshClaim(t.Context(), key); !ok || errClaim != nil {
		t.Fatal("retry after release", errClaim)
	}
	if errComplete := other.RefreshComplete(t.Context(), key, []byte("receipt")); errComplete != nil {
		t.Fatal(errComplete)
	}
	restarted := create()
	if ok, errClaim := restarted.RefreshClaim(t.Context(), key); ok || errClaim != nil {
		t.Fatal("replayed grant", errClaim)
	}
	if data, errRead := restarted.RefreshRead(t.Context(), key); errRead != nil || string(data) != "receipt" {
		t.Fatal("lost receipt", errRead)
	}
	if other.RefreshRelease(t.Context(), key) == nil {
		t.Fatal("released completed grant")
	}
}

func TestObjectRefreshJournalRefusesUnsupportedAndAmbiguousWrites(t *testing.T) {
	key := strings.Repeat("c", 64)
	t.Run("ignores_precondition", func(t *testing.T) {
		bucket := &refreshBucket{ignoreCondition: true}
		create := newObjectRefreshFixture(t, bucket)
		if claimed, errClaim := create().RefreshClaim(t.Context(), key); claimed || codex.RefreshFailureStage(errClaim) != "claim-probe" {
			t.Fatalf("probe: %v", errClaim)
		}
		bucket.mu.Lock()
		defer bucket.mu.Unlock()
		if _, exists := bucket.data[key+"/claim"]; exists {
			t.Fatal("made an unsafe claim")
		}
	})
	t.Run("lost_put", func(t *testing.T) {
		create := newObjectRefreshFixture(t, &refreshBucket{loseClaim: true})
		if claimed, errClaim := create().RefreshClaim(t.Context(), key); claimed || errClaim == nil || codex.IsRefreshPreSendError(errClaim) {
			t.Fatal("ambiguous write", errClaim)
		}
		if claimed, errClaim := create().RefreshClaim(t.Context(), key); claimed || errClaim != nil {
			t.Fatal("lost claim not retained", errClaim)
		}
	})
	t.Run("lost_delete", func(t *testing.T) {
		bucket := &refreshBucket{loseDelete: true}
		create := newObjectRefreshFixture(t, bucket)
		owner := create()
		if ok, errClaim := owner.RefreshClaim(t.Context(), key); !ok || errClaim != nil {
			t.Fatal(errClaim)
		}
		if owner.RefreshRelease(t.Context(), key) == nil {
			t.Fatal("acknowledged uncertain delete")
		}
		if ok, errClaim := create().RefreshClaim(t.Context(), key); !ok || errClaim != nil {
			t.Fatal(errClaim)
		}
		if owner.RefreshRelease(t.Context(), key) == nil {
			t.Fatal("retried stale delete")
		}
		bucket.mu.Lock()
		defer bucket.mu.Unlock()
		if bucket.deletes != 1 {
			t.Fatalf("deletes=%d", bucket.deletes)
		}
	})
}
