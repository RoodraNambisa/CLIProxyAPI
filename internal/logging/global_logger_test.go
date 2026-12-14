package logging

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementdiag"
	log "github.com/sirupsen/logrus"
)

func TestLogFormatterPrintsVersionField(t *testing.T) {
	entry := log.NewEntry(log.New())
	entry.Time = time.Date(2026, 6, 9, 11, 10, 2, 0, time.Local)
	entry.Level = log.InfoLevel
	entry.Message = "fetched latest antigravity version"
	entry.Data["version"] = "2.2.1"

	formatted, errFormat := (&LogFormatter{}).Format(entry)
	if errFormat != nil {
		t.Fatalf("Format() error = %v", errFormat)
	}

	line := string(formatted)
	if !strings.Contains(line, "version=2.2.1") {
		t.Fatalf("formatted line %q missing version field", line)
	}
}

func TestLogFormatterPrintsOnlyBoundedSafeUpstreamEvidence(t *testing.T) {
	entry := log.NewEntry(log.New())
	entry.Data = log.Fields{
		"upstream_status": 403, "upstream_stage": "upstream_request", "upstream_code": "cloudflare_challenge",
		"target_path":   managementdiag.NewManagementOnlyValueWithFallback("/?private=value", "/"),
		"response_type": "html", "content_type": "text/html", "cf_ray": "fixture-YUL",
		"response_text": managementdiag.NewManagementOnlyValueWithFallback("private management text", "Enable JavaScript"),
		"response_body": managementdiag.NewManagementOnlyValueWithFallback("private management body", "<html>token=secret-value\n"+strings.Repeat("detail ", 800)+"</html>"),
	}
	raw, err := (&LogFormatter{}).Format(entry)
	if err != nil {
		t.Fatal(err)
	}
	line := string(raw)
	for _, want := range []string{"upstream_status=403", "upstream_code=cloudflare_challenge", "response_type=html", `target_path="/"`, `response_text="Enable JavaScript"`, "response_body=", "log_preview_truncated=true"} {
		if !strings.Contains(line, want) {
			t.Fatalf("missing %q", want)
		}
	}
	if strings.Contains(line, "private management") || strings.Contains(line, "secret-value") || strings.Count(line, "\n") != 1 || len(line) > 3200 {
		t.Fatal("unsafe/unbounded diagnostic log")
	}
}

func TestLogFormatterKeepsFailureIdentityWithoutPrivateBody(t *testing.T) {
	entry := log.NewEntry(log.New())
	entry.Message = "provider request attempt failed"
	entry.Data = log.Fields{"request_id": "a5c2bae8", "auth_name": "my credential.json", "auth_index": "123abc", "provider": "codex", "status": 429, "code": "usage_limit_reached", "upstream_request_id": "upstream-fixture", "response_body": "private-body", "access_token": "private-token"}
	formatted, err := (&LogFormatter{}).Format(entry)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`request_id="a5c2bae8"`, `auth_name="my credential.json"`, "auth_index=123abc", "status=429", "code=usage_limit_reached", `upstream_request_id="upstream-fixture"`} {
		if !strings.Contains(string(formatted), want) {
			t.Fatalf("missing %q", want)
		}
	}
	if strings.Contains(string(formatted), "private-") {
		t.Fatal("private diagnostic data entered console log")
	}
}

func TestLogFormatterKeepsLocalPolicyOrigin(t *testing.T) {
	entry := log.NewEntry(log.New())
	entry.Data = log.Fields{"stage": "local_policy", "error_origin": "local", "policy": "disabled_image_generation_tool"}
	formatted, err := (&LogFormatter{}).Format(entry)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"stage=local_policy", "error_origin=local", "policy=disabled_image_generation_tool"} {
		if !strings.Contains(string(formatted), want) {
			t.Fatalf("formatted log missing %q", want)
		}
	}
}

type logFieldFixture int

func (v logFieldFixture) Format(state fmt.State, verb rune) {
	_, _ = fmt.Fprintf(state, "custom-%c-%d", verb, int(v))
}

func TestLogFormatterPreservesBufferAndCustomFields(t *testing.T) {
	const consumed, prefix = "skip:", "keep:"
	const want = prefix + `[2026-01-02 00:04:05] [ab12] [warn ] [log.go:17] example request_id="ab12" provider=<nil> auth_name="custom-v-1" model=[10 20] status=429 error=custom-v-2` + "\n"
	backing := make([]byte, 0, len(consumed)+len(want))
	buf := bytes.NewBuffer(append(backing, consumed+prefix...))
	buf.Next(len(consumed))
	// A field can reference the unused space of a caller-owned buffer.
	field := append(buf.AvailableBuffer(), byte(10), byte(20))
	entry := &log.Entry{
		Time:  time.Date(2026, 1, 2, 0, 4, 5, 0, time.FixedZone("fixture", 5*3600+45*60)),
		Level: log.WarnLevel, Caller: &runtime.Frame{File: "/fixture/log.go", Line: 17},
		Message: "example\r\n", Buffer: buf,
		Data: log.Fields{
			"request_id": "ab12", "provider": nil, "auth_name": logFieldFixture(1),
			"model": field, "status": 429, "upstream_request_id": "--------",
			"error": logFieldFixture(2), "ignored": "hidden",
		},
	}
	got, err := (&LogFormatter{}).Format(entry)
	if err != nil || string(got) != want || buf.String() != want {
		t.Fatalf("formatted=%q buffer=%q err=%v", got, buf.String(), err)
	}
	if buf.Cap() != cap(backing) {
		t.Fatal("grew a caller buffer that held the exact output")
	}
}

func TestLogFormatterLongLinesWithAndWithoutBuffer(t *testing.T) {
	message := strings.Repeat("long line ", 8192)
	name := strings.Repeat("quoted \"name\"\n", 256)
	entry := &log.Entry{Level: log.InfoLevel, Message: message + "\r\n", Data: log.Fields{"auth_name": name}}
	want := fmt.Sprintf("[0001-01-01 00:00:00] [--------] [info ] %s auth_name=%q\n", message, name)
	for _, buf := range []*bytes.Buffer{nil, bytes.NewBuffer(make([]byte, 0, 8))} {
		entry.Buffer = buf
		got, err := (&LogFormatter{}).Format(entry)
		if err != nil || string(got) != want || entry.Buffer != buf {
			t.Fatalf("buffer=%T length=%d want=%d err=%v", buf, len(got), len(want), err)
		}
	}
}

func BenchmarkLogFormatterAccess(b *testing.B) {
	formatter := &LogFormatter{}
	entry := &log.Entry{
		Time: time.Now(), Level: log.InfoLevel, Caller: &runtime.Frame{File: "/fixture/gin_logger.go", Line: 167},
		Message: `200 |         123ms |       192.0.2.1 | POST    "/v1/responses"`, Buffer: &bytes.Buffer{},
		Data: log.Fields{"request_id": "ab12cd34", "provider": "codex", "auth_name": "fixture.json", "auth_index": "fixture", "status": 200, "method": "POST", "path": "/v1/responses"},
	}
	b.ReportAllocs()
	for b.Loop() {
		entry.Buffer.Reset()
		if _, err := formatter.Format(entry); err != nil {
			b.Fatal(err)
		}
	}
}

func TestResolveLogDirectoryFollowsStartupSymlinks(t *testing.T) {
	base := t.TempDir()
	target, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("WRITABLE_PATH", base)
	link := filepath.Join(base, "logs")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("directory symlinks unavailable: %v", err)
	}
	if got := ResolveLogDirectory(&config.Config{}); got != target {
		t.Fatalf("log directory = %q, want real directory %q", got, target)
	}

	// The leaf does not exist yet when the first request creates the directory.
	t.Setenv("WRITABLE_PATH", filepath.Join(link, "missing"))
	want := filepath.Join(target, "missing", "logs")
	if got := ResolveLogDirectory(&config.Config{}); got != want {
		t.Fatalf("uncreated log directory = %q, want %q", got, want)
	}
	if _, err := os.Stat(filepath.Dir(want)); !os.IsNotExist(err) {
		t.Fatalf("resolving the directory created it: %v", err)
	}
}

func TestConfigureLogOutputPinsFallbackBeforeServerStartup(t *testing.T) {
	work := t.TempDir()
	t.Chdir(work)
	t.Setenv("WRITABLE_PATH", "")
	t.Setenv("writable_path", "")
	cfg := &config.Config{AuthDir: t.TempDir()}
	want, err := filepath.EvalSymlinks(cfg.AuthDir)
	if err != nil {
		t.Fatal(err)
	}
	want = filepath.Join(want, "logs")

	previousDir, previousLimits := startupLogDir, requestLogLimits.Load()
	previousOutput := log.StandardLogger().Out
	t.Cleanup(func() {
		writerMu.Lock()
		defer writerMu.Unlock()
		stopLogDirCleanerLocked()
		startupLogDir = previousDir
		requestLogLimits.Store(previousLimits)
		log.SetOutput(previousOutput)
		if logWriter != nil {
			if errClose := logWriter.Close(); errClose != nil {
				t.Error(errClose)
			}
			logWriter = nil
		}
	})
	// The CLI configures global logging before constructing the API server.
	if err := ConfigureLogOutput(cfg); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(work, "logs"), 0o700); err != nil {
		t.Fatal(err)
	}
	next := *cfg
	next.LoggingToFile = true
	next.RequestLogRetention.Days = 1
	dir := ResolveLogDirectory(&next)
	if dir != want {
		t.Fatalf("server resolved %q, want startup fallback %q", dir, want)
	}
	before := requestLogLimits.Load()
	commit, err := PrepareLogOutput(&next, dir)
	if err != nil {
		t.Fatal(err)
	}
	if logWriter != nil || requestLogLimits.Load() != before {
		t.Fatal("preparing output changed the active writer or retention policy")
	}
	commit()
	if logWriter == nil || logWriter.Filename != filepath.Join(want, MainLogName) || requestLogLimits.Load().days != 1 {
		t.Fatal("commit did not publish the writer and retention in the startup directory")
	}
}
