package codex

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func journalTestClient(dir string, transport roundTripFunc) *CodexAuth {
	client := NewCodexAuth(&config.Config{AuthDir: dir})
	client.httpClient.Transport = transport
	return client
}

func journalResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func journalSuccess(access, grant string) *http.Response {
	return journalResponse(200, fmt.Sprintf(`{"access_token":%q,"refresh_token":%q,"expires_in":3600}`, access, grant))
}

type lostRefreshBody struct{ io.ReadCloser }

func (lostRefreshBody) Read([]byte) (int, error) { return 0, errors.New("secret-body") }
func (lostRefreshBody) Close() error             { return errors.New("secret-close") }

func TestRefreshOutcomePersistsWithoutDiagnosticsLeaks(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		status                 int
		body, stage, rejection string
	}{
		{"accepted_then_lost", 0, "", "transport", ""},
		{"canceled_after_read", -1, "", "transport", ""},
		{"dial_error_after_body_read", -2, "", "transport", ""},
		{"lost_body", -3, "", "response-read", ""},
		{"redirect", 307, "", "response-status", ""},
		{"redirect_permanent", 308, "", "response-status", ""},
		{"ratelimit", 429, `{"error":"invalid_grant"}`, "response-status", ""},
		{"unavailable", 503, `{"error":"refresh_token_reused"}`, "response-status", ""},
		{"opaque_401", 401, "secret-response", "response-status", ""},
		{"free_text", 400, `{"message":"invalid_grant secret"}`, "response-status", ""},
		{"html", 403, "<html>secret-invalid_grant</html>", "response-status", ""},
		{"truncated", 200, `{"access_token":"secret-access"`, "response-decode", ""},
		{"missing_grant", 200, `{"access_token":"secret-access","expires_in":3600}`, "response-decode", ""},
		{"blank_access", 200, `{"access_token":" ","refresh_token":"secret","expires_in":60}`, "response-decode", ""},
		{"invalid_expiry", 200, `{"access_token":"secret","refresh_token":"secret","expires_in":0}`, "response-decode", ""},
		{"overflow", 200, `{"access_token":"secret","refresh_token":"secret","expires_in":9223372036854775807}`, "response-decode", ""},
		{"wrong_type", 200, `{"access_token":10,"refresh_token":"secret","expires_in":60}`, "response-decode", ""},
		{"oversize", 200, strings.Repeat("x", maxRefreshResponseBytes+1), "response-read", ""},
		{"invalid_grant", 400, `{"error":"invalid_grant","error_description":"secret-body"}`, "response-status", "invalid_grant"},
		{"client", 401, `{"error":"invalid_client","error_description":"secret-body"}`, "response-status", "invalid_client"},
		{"nested_reused", 401, `{"error":{"code":"refresh_token_reused","message":"secret-body"}}`, "response-status", "refresh_token_reused"},
		{"expired", 400, `{"code":"refresh_token_expired"}`, "response-status", "refresh_token_expired"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			calls := 0
			transport := func(req *http.Request) (*http.Response, error) {
				calls++
				if req.GetBody != nil {
					t.Fatal("grant body is replayable")
				}
				if errParse := req.ParseForm(); errParse != nil || req.PostForm.Get("refresh_token") != "secret-grant" {
					t.Fatal("missing grant")
				}
				switch tc.status {
				case 0:
					return nil, errors.New("secret-proxy-url")
				case -1:
					return nil, context.Canceled
				case -2:
					return nil, &net.OpError{Op: "dial", Err: errors.New("secret-proxy-url")}
				case -3:
					return &http.Response{StatusCode: 200, Body: lostRefreshBody{}}, nil
				}
				resp := journalResponse(tc.status, tc.body)
				resp.Header.Set("Location", "https://example.invalid/secret-redirect")
				return resp, nil
			}
			for range 2 {
				data, errRefresh := journalTestClient(dir, transport).RefreshTokensWithRetry(t.Context(), " secret-grant ", 3)
				var rejected *RefreshRejectedError
				if data != nil || errRefresh == nil || IsRefreshPreSendError(errRefresh) || errors.Is(errRefresh, context.Canceled) || strings.Contains(errRefresh.Error(), "secret") {
					t.Fatalf("unsafe failure: %v", errRefresh)
				}
				wrapped := fmt.Errorf("credential: %w", errRefresh)
				if RefreshFailureStage(wrapped) != tc.stage || RefreshOutcomeUnknown(wrapped) != (tc.rejection == "") {
					t.Fatalf("unexpected outcome %v", wrapped)
				}
				if tc.rejection != "" && (!errors.As(wrapped, &rejected) || rejected.Code != tc.rejection || rejected.RejectionStatus() != tc.status) {
					t.Fatalf("unexpected rejection %v", wrapped)
				}
				if tc.rejection == "" && !strings.Contains(errRefresh.Error(), RefreshOutcomeUnknownCode) {
					t.Fatal("missing stable code")
				}
			}
			if calls != 1 {
				t.Fatalf("grant submitted %d times", calls)
			}
		})
	}
}

func TestRefreshCoalescesOwnersAndIsolatesWaiters(t *testing.T) {
	dir := t.TempDir()
	var calls atomic.Int32
	entered := make(chan struct{})
	unblock := make(chan struct{})
	transport := func(req *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			close(entered)
		}
		<-unblock
		if req.Context().Err() != nil {
			t.Error("caller canceled the shared exchange")
		}
		return journalSuccess("fresh-access", "rotated"), nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	type reply struct {
		data *CodexTokenData
		err  error
	}
	const waiters = 40
	results := make(chan reply, waiters+1)
	run := func(ctx context.Context) {
		data, errRefresh := journalTestClient(dir, transport).RefreshTokens(ctx, "shared")
		results <- reply{data, errRefresh}
	}
	go run(ctx)
	<-entered
	cancel()
	canceled, cancelWaiter := context.WithCancel(t.Context())
	cancelWaiter()
	if _, errWait := journalTestClient(dir, transport).RefreshTokens(canceled, "shared"); !errors.Is(errWait, context.Canceled) {
		t.Errorf("waiter cancellation = %v", errWait)
	}
	var ready sync.WaitGroup
	ready.Add(waiters)
	for range waiters {
		go func() { ready.Done(); run(t.Context()) }()
	}
	ready.Wait()
	// Another grant and another store must not wait for or adopt this result.
	for _, other := range []struct{ dir, grant string }{{dir, "different"}, {t.TempDir(), "shared"}} {
		client := journalTestClient(other.dir, func(*http.Request) (*http.Response, error) {
			return journalSuccess("independent", "new-independent"), nil
		})
		if value, errRefresh := client.RefreshTokens(t.Context(), other.grant); errRefresh != nil || value.AccessToken != "independent" {
			t.Errorf("independent refresh: %v", errRefresh)
		}
	}
	close(unblock)
	for range waiters + 1 {
		response := <-results
		if response.err != nil || response.data == nil || response.data.AccessToken != "fresh-access" {
			t.Fatalf("shared response: %v", response.err)
		}
		response.data.AccessToken = "changed-by-waiter"
	}
	late, errLate := journalTestClient(dir, transport).RefreshTokens(t.Context(), "shared")
	if errLate != nil || late.AccessToken != "fresh-access" || calls.Load() != 1 {
		t.Fatalf("late receipt: calls=%d err=%v", calls.Load(), errLate)
	}
}

func TestRefreshJournalSurvivesProcessRestart(t *testing.T) {
	if dir := os.Getenv("CPA_REFRESH_TEST_CHILD_DIR"); dir != "" {
		client := journalTestClient(dir, func(req *http.Request) (*http.Response, error) {
			if errParse := req.ParseForm(); errParse != nil {
				t.Fatal(errParse)
			}
			switch req.Form.Get("refresh_token") {
			case "first":
				return journalSuccess("access-one", "second"), nil
			case "second":
				return journalSuccess("access-two", "third"), nil
			case "lost":
				return nil, io.ErrUnexpectedEOF
			case "crash":
				os.Exit(0)
			}
			return nil, errors.New("unexpected grant")
		})
		for _, grant := range []string{"first", "second", "lost", "crash"} {
			_, errRefresh := client.RefreshTokens(t.Context(), grant)
			if errRefresh != nil && grant != "lost" {
				t.Fatal(errRefresh)
			}
		}
		t.Fatal("no exchange")
	}
	dir := t.TempDir()
	binary, errBinary := os.Executable()
	if errBinary != nil {
		t.Fatal(errBinary)
	}
	child := exec.CommandContext(t.Context(), binary, "-test.run=^TestRefreshJournalSurvivesProcessRestart$")
	child.Dir = dir
	child.Env = []string{"CPA_REFRESH_TEST_CHILD_DIR=" + dir, "TMPDIR=" + os.TempDir()}
	if output, errRun := child.CombinedOutput(); errRun != nil {
		t.Fatalf("child: %v %s", errRun, output)
	}
	client := journalTestClient(dir, func(*http.Request) (*http.Response, error) { t.Fatal("replayed grant after restart"); return nil, nil })
	for _, grant := range []string{"first", "second"} {
		data, errRefresh := client.RefreshTokens(t.Context(), grant)
		if errRefresh != nil || data.AccessToken != "access-two" || data.RefreshToken != "third" {
			t.Fatalf("missing rotation: %v", errRefresh)
		}
	}
	for grant, stage := range map[string]string{"lost": "transport", "crash": "pending"} {
		if _, errRefresh := client.RefreshTokens(t.Context(), grant); !RefreshOutcomeUnknown(errRefresh) || RefreshFailureStage(errRefresh) != stage {
			t.Fatalf("%s: %v", stage, errRefresh)
		}
	}
}

func putTestReceipt(t *testing.T, journal RefreshJournal, from, to string, expiry time.Time) {
	t.Helper()
	key := refreshGrantKey(ClientID, from)
	if ok, errClaim := journal.RefreshClaim(t.Context(), key); errClaim != nil || !ok {
		t.Fatal("failed to claim test grant", errClaim)
	}
	data, errEncode := encodeRefreshReceipt(from, key, &CodexTokenData{AccessToken: "secret-access-" + from, RefreshToken: to, Expire: expiry.Format(time.RFC3339)}, nil)
	if errEncode != nil {
		t.Fatal(errEncode)
	}
	if errComplete := journal.RefreshComplete(t.Context(), key, data); errComplete != nil {
		t.Fatal(errComplete)
	}
}

func TestRefreshReceiptExpiryChainAndCorruption(t *testing.T) {
	journal := &memoryRefreshJournal{}
	expired := time.Now().Add(-time.Minute)
	future := time.Now().Add(time.Hour)
	putTestReceipt(t, journal, "same", "same", future)
	putTestReceipt(t, journal, "stale-same", "stale-same", expired)
	putTestReceipt(t, journal, "expired", "unused", expired)
	putTestReceipt(t, journal, "stale", "newer", expired)
	putTestReceipt(t, journal, "newer", "latest", future)
	putTestReceipt(t, journal, "cycle1", "cycle2", future)
	putTestReceipt(t, journal, "cycle2", "cycle1", future)
	putTestReceipt(t, journal, "pending-next", "in-flight", future)
	journal.receipts[refreshGrantKey(ClientID, "in-flight")] = []byte(PendingRefreshReceipt)
	journal.receipts[refreshGrantKey(ClientID, "swapped")] = journal.receipts[refreshGrantKey(ClientID, "same")]
	journal.receipts[refreshGrantKey(ClientID, "malformed")] = []byte("secret-invalid")
	journal.receipts[refreshGrantKey(ClientID, "stage-injection")] = []byte(`{"stage":"secret-body"}`)
	journal.receipts[refreshGrantKey(ClientID, "rejected-injection")] = []byte(`{"rejected":"secret-body"}`)
	client := journalTestClient(t.TempDir(), func(*http.Request) (*http.Response, error) { t.Fatal("unexpected request"); return nil, nil })
	ctx := WithRefreshJournal(t.Context(), journal)
	for grant, want := range map[string]string{"same": "same", "stale": "latest"} {
		got, errRefresh := client.RefreshTokens(ctx, grant)
		if errRefresh != nil || got.RefreshToken != want {
			t.Fatalf("wrong terminal token: %v", errRefresh)
		}
	}
	for grant, stage := range map[string]string{
		"stale-same": "receipt-expired", "expired": "receipt-expired", "cycle1": "receipt-cycle", "pending-next": "pending",
		"malformed": "receipt-decode", "swapped": "receipt-decode", "stage-injection": "unknown", "rejected-injection": "receipt-decode",
	} {
		got, errRefresh := client.RefreshTokensWithRetry(ctx, grant, 3)
		if got != nil || !RefreshOutcomeUnknown(errRefresh) || RefreshFailureStage(errRefresh) != stage || strings.Contains(errRefresh.Error(), "secret") {
			t.Fatalf("want %s got %v", stage, errRefresh)
		}
	}
}

type failingRefreshJournal struct {
	memoryRefreshJournal
	failure string
}

func (j *failingRefreshJournal) RefreshClaim(ctx context.Context, key string) (bool, error) {
	switch j.failure {
	case "claim":
		return false, errors.New("secret-claim")
	case "receipt-read", "claim-released":
		return false, nil
	}
	return j.memoryRefreshJournal.RefreshClaim(ctx, key)
}

func (j *failingRefreshJournal) RefreshRead(ctx context.Context, key string) ([]byte, error) {
	if j.failure == "receipt-read" {
		return nil, errors.New("secret-read")
	}
	return j.memoryRefreshJournal.RefreshRead(ctx, key)
}

func (j *failingRefreshJournal) RefreshComplete(context.Context, string, []byte) error {
	return errors.New("secret-write")
}
func (j *failingRefreshJournal) RefreshRelease(context.Context, string) error {
	return errors.New("secret-release")
}

func TestRefreshStorageFailureNeverFallsBack(t *testing.T) {
	for _, stage := range []string{"claim", "receipt-read", "receipt-write", "claim-release", "claim-released"} {
		t.Run(stage, func(t *testing.T) {
			journal := &failingRefreshJournal{failure: stage}
			calls := 0
			dir := t.TempDir()
			client := journalTestClient(dir, func(*http.Request) (*http.Response, error) {
				calls++
				if stage == "claim-release" {
					return nil, &net.DNSError{Err: "secret-dns"}
				}
				return journalSuccess("new", "rotated"), nil
			})
			client.SetRefreshJournal(journal)
			data, errRefresh := client.RefreshTokens(t.Context(), "initial")
			if data != nil || RefreshFailureStage(errRefresh) != stage || strings.Contains(errRefresh.Error(), "secret") || IsRefreshPreSendError(errRefresh) != (stage == "claim-released") {
				t.Fatalf("failure %s: %v", stage, errRefresh)
			}
			if stage == "receipt-write" || stage == "claim-release" {
				if _, errAgain := client.RefreshTokensWithRetry(t.Context(), "initial", 3); RefreshFailureStage(errAgain) != "pending" || calls != 1 {
					t.Fatalf("lost pending claim: calls=%d err=%v", calls, errAgain)
				}
			} else if calls != 0 {
				t.Fatal("unowned refresh sent")
			}
			if _, errStat := os.Stat(filepath.Join(dir, refreshDirectory)); !errors.Is(errStat, os.ErrNotExist) {
				t.Fatal("fell back to local directory")
			}
		})
	}
}

func TestRefreshProxyFailureAndStorageMetadata(t *testing.T) {
	dir := t.TempDir()
	client := NewCodexAuthWithProxyURL(&config.Config{AuthDir: dir}, "invalid-scheme://secret-user:secret-password@fixture.invalid")
	client.httpClient.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid proxy fell back to direct access")
		return nil, nil
	})
	if _, errRefresh := client.RefreshTokens(t.Context(), "proxy-fixture"); !IsRefreshPreSendError(errRefresh) || strings.Contains(errRefresh.Error(), "secret") {
		t.Fatalf("proxy: %v", errRefresh)
	}
	working := journalTestClient(dir, func(*http.Request) (*http.Response, error) { return journalSuccess("new-access", "new-grant"), nil })
	rotated, errRefresh := working.RefreshTokens(t.Context(), "proxy-fixture")
	if errRefresh != nil {
		t.Fatal(errRefresh)
	}
	original := map[string]any{"access_token": "old-access", "refresh_token": "old-grant", "refreshToken": "old-grant", "last_refresh": "old-time", "note": "keep"}
	storage := &CodexTokenStorage{Metadata: original, IDToken: "initial-id", Email: "fixture@example.invalid"}
	working.UpdateTokenStorage(storage, rotated)
	raw, errMarshal := storage.MarshalTokenData()
	if errMarshal != nil || strings.Contains(string(raw), "old-") || storage.Metadata["note"] != "keep" || original["access_token"] != "old-access" || storage.IDToken != "initial-id" || storage.Email == "" {
		t.Fatal("stale metadata or lost identity", errMarshal)
	}
}

func TestRefreshReceiptReadCannotReleaseOrReclaimPendingGrant(t *testing.T) {
	journal := &memoryRefreshJournal{}
	grant := "fictional-grant"
	key := refreshGrantKey(ClientID, grant)
	requirePending := func() {
		t.Helper()
		data, err := ReadRefreshReceipt(t.Context(), journal, grant)
		if data != nil || !RefreshOutcomeUnknown(err) || RefreshFailureStage(err) != "pending" || IsRefreshPreSendError(err) {
			t.Fatalf("non-authoritative receipt allowed replay: %v", err)
		}
	}
	requirePending()
	if claimed, err := journal.RefreshClaim(t.Context(), key); err != nil || !claimed {
		t.Fatal("missing read created a claim", err)
	}
	requirePending()
	if claimed, err := journal.RefreshClaim(t.Context(), key); err != nil || claimed {
		t.Fatal("pending read released the original claim", err)
	}
	if err := journal.RefreshRelease(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	requirePending()
	expired := time.Now().Add(-time.Hour)
	putTestReceipt(t, journal, grant, "next-grant", expired)
	if _, err := ReadRefreshReceipt(t.Context(), journal, grant); RefreshFailureStage(err) != "receipt-expired" {
		t.Fatal(err)
	}
	putTestReceipt(t, journal, "next-grant", "latest", time.Now().Add(time.Hour))
	data, err := ReadRefreshReceipt(t.Context(), journal, grant)
	if err != nil || data == nil || data.RefreshToken != "latest" {
		t.Fatal("read-only follow-up lost successor", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = ReadRefreshReceipt(ctx, journal, grant); !errors.Is(err, context.Canceled) {
		t.Fatal("read ignored cancellation")
	}
}

func TestRefreshReceiptOldRejectionHasNoInventedStatus(t *testing.T) {
	for _, body := range []string{`{"rejected":"invalid_client"}`, `{"rejected":"invalid_client","http_status":502}`} {
		_, err := decodeRefreshReceipt("fixture", "fixture", []byte(body))
		var rejected *RefreshRejectedError
		if !errors.As(err, &rejected) || rejected.RejectionStatus() != 0 || rejected.ExecutionResultErrorCode() != "invalid_client" {
			t.Fatalf("unexpected rejection: %v", err)
		}
	}
}
