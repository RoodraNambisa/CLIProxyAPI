//go:build !windows

package test

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/tidwall/gjson"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

// Exercise the actual release binary, without coupling ordinary unit tests to a build directory.
var recoveryServer = flag.String("recovery-server", "", "absolute path to the local CPA binary under test")

func TestUsageRestartRecovery(t *testing.T) {
	if *recoveryServer == "" {
		t.Skip("tools/verify.sh supplies the freshly built server")
	}
	if !filepath.IsAbs(*recoveryServer) {
		t.Fatal("expected an absolute path to the test server")
	}
	root := t.TempDir()
	snapshot := filepath.Join(root, "logs", usage.StatisticsFileName)
	read := func() []byte {
		t.Helper()
		data, err := os.ReadFile(snapshot)
		if err != nil || len(data) < 2 {
			t.Fatalf("cannot read non-empty usage snapshot: %v", err)
		}
		return data
	}
	write := func(data []byte) {
		t.Helper()
		if err := os.WriteFile(snapshot, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	var backup []byte
	run := func(step string, test func(*testing.T, recoveryClient)) {
		t.Helper()
		if !t.Run(step, func(t *testing.T) {
			api := startRecoveryServer(t, root, step != "disabled")
			test(t, api)
		}) {
			t.FailNow()
		}
	}
	run("initial", func(t *testing.T, api recoveryClient) {
		api.importDetails(t, 1, 2, 3)
		backup = api.verify(t, 3, 36, []string{"fixture-2", "fixture-3"})
	})
	run("restart", func(t *testing.T, api recoveryClient) {
		api.verify(t, 3, 36, []string{"fixture-2", "fixture-3"})
	})
	saved := read()
	damaged := saved[:len(saved)/2]
	write(damaged)

	// A failed restore must keep late arrivals separate from the damaged file.
	run("truncated", func(t *testing.T, api recoveryClient) {
		if api.restore.Get("status").Str != "failed" ||
			api.restore.Get("error_code").Str != "usage_snapshot_restore_failed" ||
			api.restore.Get("applied").Bool() {
			t.Fatalf("incorrect restore status %s", api.restore)
		}
		api.importDetails(t, 4)
	})
	if !bytes.Equal(read(), damaged) {
		t.Fatal("startup or shutdown overwrote an unapplied snapshot")
	}
	if _, err := os.Stat(usage.PendingStatisticsFilePath(snapshot)); err != nil {
		t.Fatal(err)
	}
	write(saved)
	// The pending record must survive repair and be applied exactly once.
	for _, step := range []string{"repaired", "repeat"} {
		run(step, func(t *testing.T, api recoveryClient) {
			api.verify(t, 4, 50, []string{"fixture-3", "fixture-4"})
		})
	}
	saved = read()
	run("disabled", func(t *testing.T, api recoveryClient) {
		count := api.request(t, "usage/meta", nil).Get("usage.total_requests")
		if api.restore.Get("status").Str != "disabled" || !count.Exists() || count.Int() != 0 {
			t.Fatal("unexpected restore with persistence off")
		}
	})
	if !bytes.Equal(read(), saved) {
		t.Fatal("disabled persistence changed existing history")
	}
	t.Run("separate-instance", func(t *testing.T) {
		api := startRecoveryServer(t, t.TempDir(), true)
		api.request(t, "usage/import", backup)
		api.verify(t, 3, 36, []string{"fixture-2", "fixture-3"})
	})
}

type recoveryClient struct {
	url, key string
	client   *http.Client
	restore  gjson.Result
}

func startRecoveryServer(t *testing.T, root string, persist bool) recoveryClient {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().(*net.TCPAddr)
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(root, "config.yaml")
	for _, dir := range []string{"auth", "logs"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	body := fmt.Sprintf(`host: "127.0.0.1"
port: %d
auth-dir: %q
api-keys: [%q]
remote-management:
  allow-remote: false
  disable-control-panel: true
  disable-auto-update-panel: true
logging-to-file: false
request-log: false
request-error-log: false
usage-statistics-enabled: true
usage-statistics-memory-max-details: 2
usage-statistics-persistence-enabled: %t
usage-statistics-persist-interval-seconds: 1
usage-statistics-detail-retention-days: 0
`, addr.Port, filepath.Join(root, "auth"), uuid.NewString(), persist)
	if err := os.WriteFile(config, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	api := recoveryClient{
		url: "http://" + addr.String() + "/v0/management/", key: uuid.NewString(),
		client: &http.Client{
			Transport:     &http.Transport{},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	cmd := exec.Command(*recoveryServer, "--local-model", "--no-browser", "--config", config)
	cmd.Dir = root
	// Do not inherit real credentials, remote stores or proxy settings.
	cmd.Env = []string{"HOME=" + root, "TMPDIR=" + root, "WRITABLE_PATH=" + root, "PATH=/usr/bin:/bin", "TZ=UTC", "MANAGEMENT_PASSWORD=" + api.key}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		api.client.CloseIdleConnections()
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-done:
			if waitErr != nil {
				t.Errorf("server exit: %v", waitErr)
			}
		case <-time.After(20 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("server did not stop gracefully")
		}
	})
	readiness, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for {
		startup, err := api.call(readiness, "startup/status", nil)
		if err == nil && startup.Get("ready").Bool() {
			history, err := api.call(readiness, "storage/history", nil)
			if err != nil {
				t.Fatal(err)
			}
			api.restore = history.Get("usage.restore")
			switch api.restore.Get("status").Str {
			case "completed", "failed", "disabled":
				return api
			}
		}
		select {
		case <-done:
			t.Fatalf("early server exit: %v", waitErr)
		case <-readiness.Done():
			t.Fatalf("not ready, startup=%s restore=%s err=%v", startup, api.restore, err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (api recoveryClient) call(ctx context.Context, path string, body []byte) (gjson.Result, error) {
	method := http.MethodGet
	if body != nil {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, api.url+path, bytes.NewReader(body))
	if err != nil {
		return gjson.Result{}, err
	}
	req.Header.Set("Authorization", "Bearer "+api.key)
	req.Header.Set("Content-Type", "application/json")
	res, err := api.client.Do(req)
	if err != nil {
		return gjson.Result{}, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return gjson.Result{}, err
	}
	if res.StatusCode != http.StatusOK || !gjson.ValidBytes(data) {
		return gjson.Result{}, fmt.Errorf("invalid response from %s (%s)", path, res.Status)
	}
	return gjson.ParseBytes(data), nil
}

func (api recoveryClient) request(t *testing.T, path string, body []byte) gjson.Result {
	t.Helper()
	result, err := api.call(t.Context(), path, body)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func (api recoveryClient) importDetails(t *testing.T, ids ...int) {
	t.Helper()
	var data bytes.Buffer
	data.WriteString(`{"version":1,"usage":{"apis":{"fixture":{"models":{"demo":{"details":[`)
	for i, n := range ids {
		if i != 0 {
			data.WriteByte(',')
		}
		fmt.Fprintf(&data, `{"timestamp":"2026-01-01T00:00:0%dZ","request_id":"fixture-%d","failed":%t,"tokens":{"input_tokens":%d,"output_tokens":10,"total_tokens":%d}}`, n, n, n == 2, n, 10+n)
	}
	data.WriteString(`]}}}}}}`)
	if got := api.request(t, "usage/import", data.Bytes()).Get("added").Int(); got != int64(len(ids)) {
		t.Fatalf("imported %d, expected %d", got, len(ids))
	}
}

func (api recoveryClient) verify(t *testing.T, requests, tokens int64, want []string) []byte {
	t.Helper()
	snapshot := api.request(t, "usage/export", nil)
	totals := snapshot.Get("usage")
	if snapshot.Get("version").Int() != 2 ||
		totals.Get("total_requests").Int() != requests ||
		totals.Get("total_tokens").Int() != tokens ||
		totals.Get("failure_count").Int() != 1 {
		t.Fatalf("unexpected totals after restore: %s", totals)
	}
	var got []string
	for _, detail := range totals.Get("apis.fixture.models.demo.details").Array() {
		got = append(got, detail.Get("request_id").Str)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("retained %v, expected %v", got, want)
	}
	return []byte(snapshot.Raw)
}
