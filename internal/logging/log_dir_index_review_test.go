package logging

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func windowFixture(i int) LogFile {
	id := strconv.Itoa(i)
	return LogFile{Name: "row-" + id, ID: id, Timestamp: time.Unix(int64(i), 0), Size: int64(i + 1), Kind: LogRequest}
}

func TestLogDirectoryIndexCapacityAndIncrementalAccounting(t *testing.T) {
	// Exercise the production bound without creating 131,072 files on disk.
	v := newInventory()
	var files logCandidates
	const n = maxLogIndexFiles + 3
	for i := range n {
		v.collect(&files, windowFixture(i), maxLogIndexFiles)
	}
	v.collect(&files, LogFile{Kind: LogMain, Name: MainLogName, Size: 2}, maxLogIndexFiles)
	v.collect(&files, LogFile{Kind: LogMain, Name: "main.log.1", order: 1, Size: 3}, maxLogIndexFiles)
	v.finish(files)
	check := func(first, last int) {
		t.Helper()
		if !v.partial || len(v.requests) != maxLogIndexFiles-2 || len(v.byName) != len(v.requests) || len(v.byID) != len(v.requests) {
			t.Fatalf("invalid bounded inventory: %d retained", len(v.requests))
		}
		if v.requests[0].ID != strconv.Itoa(first) || v.requests[len(v.requests)-1].ID != strconv.Itoa(last) ||
			len(v.mains) != 2 || v.mains[1].Name != MainLogName || v.groups[LogMain] != (LogGroup{Count: 2, Bytes: 5}) {
			t.Fatal("wrong retained window or active file lost")
		}
		count := last + 1
		if g := v.groups[LogRequest]; g.Count != count || g.Bytes != int64(count)*int64(count+1)/2 {
			t.Fatalf("disk totals changed on index eviction: %+v", g)
		}
	}
	check(5, n-1)
	newest := windowFixture(n)
	newest.inspected = true
	if !v.mergeRequest(newest, maxLogIndexFiles) || !v.mergeRequest(newest, maxLogIndexFiles) {
		t.Fatal("new publication rejected")
	}
	check(6, n)
	if v.pending != len(v.requests)-1 || v.mergeRequest(windowFixture(2), maxLogIndexFiles) {
		t.Fatal("out-of-window notification must request reconciliation")
	}
	check(6, n)
}

func TestLogDirectoryIndexUnorderedScanAndRecovery(t *testing.T) {
	const limit = 4
	v := newInventory()
	var files logCandidates
	for _, i := range []int{1, 8, 10, 2, 5, 4, 9, 7, 7, 0} {
		v.collect(&files, windowFixture(i), limit)
	}
	v.finish(files)
	for i, want := range []string{"7", "8", "9", "10"} {
		if v.requests[i].ID != want {
			t.Fatal("directory iteration order affected the retained requests")
		}
	}
	if v.groups[LogRequest].Count != 9 || !v.partial {
		t.Fatal(v.groups)
	}

	dir := t.TempDir()
	idx := DirectoryIndex(dir)
	// Simulate an overflowed snapshot and a missed notification while the
	// large-directory change delay would otherwise suppress the next walk.
	idx.mu.Lock()
	idx.logInventory = v
	idx.scannedAt = time.Now()
	idx.available = true
	idx.groups[LogOther] = LogGroup{Count: logDirectoryBatch}
	idx.missed++
	idx.mu.Unlock()
	writeIndexFixture(t, dir, 1, "first")
	DirectoryIndex(dir)
	waitForLogIndex(t, idx, 1)
	status := idx.Status()
	if status.Partial || status.TotalBytes != 5 || status.Groups[LogRequest].Count != 1 {
		t.Fatalf("reconciliation did not clear overflow: %+v", status)
	}
}

func TestLogDirectoryIndexOwnershipAndCustomRoutes(t *testing.T) {
	dir := t.TempDir()
	other := []string{
		"backup-2026-12-14T120000-1.log",
		"error-database-2026-12-14T120000-deadbeef.log",
		"error--2026-12-14T120000-123.log",
		"main.log.01", "main.log.0.gz", "other.tmp", "request-body-not-cpa.tmp",
	}
	for _, name := range other {
		writeLogFile(t, filepath.Join(dir, name), 50, time.Now())
	}
	for _, name := range []string{"request-body-123.tmp", ".request-log-222.tmp", "response-body-3.tmp"} {
		writeLogFile(t, filepath.Join(dir, name), 12, time.Now())
	}
	const custom = "=== REQUEST INFO ===\nURL: /custom/endpoint?key=hidden\nMethod: POST\n"
	const customName = "custom-endpoint-2026-12-14T120000-00000001.log"
	if err := os.WriteFile(filepath.Join(dir, customName), []byte(custom), 0600); err != nil {
		t.Fatal(err)
	}
	writeLogContents(t, filepath.Join(dir, "error-9-8-backend-api-codex-responses-compact-2026-12-14T120000-abcdef12.log"),
		[]byte("=== REQUEST INFO ===\r\nURL: /backend-api/codex/responses/compact\r\nMethod: POST\r\n"), time.Now())
	idx := DirectoryIndex(dir)
	status := idx.Status()
	if status.Groups[LogOther].Count != len(other) || status.Groups[LogTemporary].Count != 3 ||
		status.Groups[LogMain].Count != 0 || status.Groups[LogError].Count != 1 || status.Groups[LogRequest].Count != 1 {
		t.Fatal(status.Groups)
	}
	page, _, _ := idx.RequestPage(time.Time{}, "", 2, nil)
	for _, f := range page {
		if f.Kind == LogError && f.Path != "/backend-api/codex/responses/compact" {
			t.Errorf("collision lost route: %q", f.Path)
		}
		if f.Kind == LogRequest && idx.InspectRequest(f).Path != "/custom/endpoint" {
			t.Error("missing custom route")
		}
	}
	policy := LogPrunePolicy{Kind: "all", All: true}
	preview, err := PruneLogFiles(t.Context(), dir, "", policy, true, "")
	if err != nil || preview.MatchedFiles != 2 {
		t.Fatal(preview, err)
	}
	result, err := PruneLogFiles(t.Context(), dir, "", policy, false, preview.Version)
	if err != nil || result.RemovedFiles != 2 {
		t.Fatal(result, err)
	}
	for _, name := range other {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("unrelated file removed: %s", name)
		}
	}
}

func TestLogDirectoryIndexMetadataBoundaries(t *testing.T) {
	dir := t.TempDir()
	const info = "=== REQUEST INFO ===\r\nURL: /v1/responses?key=hidden\r\nTimestamp: 2026-12-14T12:01:02.123456789+09:00\r\n\r\n"
	const body = "=== REQUEST BODY ===\r\n{\"model\":\"demo-1\"}\r\n\r\n"
	const api = "=== API REQUEST ===\nAuth: provider=demo, auth_index=ref123\nHeaders:\nAuth Index: hidden\n\n"
	const response = "=== RESPONSE ===\nStatus: 206\n\n"
	raw := info + body + api + response + strings.Repeat("x", metadataHead+metadataTail) + "\n=== REQUEST INFO ===\nURL: /hidden\n=== RESPONSE ===\nStatus: 500\n"
	writeIndexFixture(t, dir, 1, raw)
	writeIndexFixture(t, dir, 2, info+"=== API REQUEST forged ===\nAuth Index: hidden\n\n=== API REQUEST 2 ===\nAuth: auth_id=hidden, label=hidden\n\n")
	writeIndexFixture(t, dir, 3, info+"=== API WEBSOCKET TIMELINE ===\nEvent: api.websocket.request\nAuth: auth_index=ws123\nHeaders:\nAuth: auth_index=hidden\n")
	idx := DirectoryIndex(dir)
	page, total, _ := idx.RequestPage(time.Time{}, "", 4, nil)
	if total != 3 {
		t.Fatal(total)
	}
	for _, item := range page {
		got := idx.InspectRequest(item)
		if !got.Indexed || got.Path != "/v1/responses" || got.StartedAt.Format(time.RFC3339Nano) != "2026-12-14T03:01:02.123456789Z" || got.Timestamp != item.Timestamp {
			t.Fatalf("time or route changed: %+v", got)
		}
		if strings.Contains(fmt.Sprint(got), "hidden") {
			t.Fatal("retained an unlabelled field")
		}
		switch got.RequestID {
		case "00000001":
			if got.AuthIndex != "ref123" || got.Model != "demo-1" || got.Status != 206 {
				t.Fatalf("metadata crossed section boundaries: %+v", got)
			}
		case "00000002":
			if got.AuthIndex != "" {
				t.Fatal("invented an auth reference")
			}
		case "00000003":
			if got.AuthIndex != "ws123" {
				t.Fatal("websocket metadata not recognized")
			}
		}
	}
}

func TestLogDirectoryIndexScanReplaysMoreThanOneQueue(t *testing.T) {
	dir := t.TempDir()
	idx := &LogIndex{
		dir: dir, ctx: t.Context(), logInventory: newInventory(),
		scanning: true, arrivals: make(map[string]struct{}),
	}
	const count = logDirectoryBatch + 17
	const raw = "=== REQUEST INFO ===\nURL: /v1/responses\n\n=== RESPONSE ===\nStatus: 201\n"
	for i := range count {
		name := filepath.Base(writeIndexFixture(t, dir, i, raw))
		idx.publish(name)
	}
	if len(idx.arrivals) != count || idx.dirty {
		t.Fatalf("lost publications across queue drains: %d", len(idx.arrivals))
	}
	idx.StartMetadataIndex()
	logIndexes.scans <- struct{}{}
	idx.scan(time.Now(), nil)
	status := idx.Status()
	if status.Indexing || status.Partial || status.TotalBytes != int64(count*len(raw)) || idx.pending != 0 {
		t.Fatalf("incorrect merge: %+v", status)
	}
	page, n, _ := idx.RequestPage(time.Time{}, "", count, nil)
	if n != count || len(page) != count {
		t.Fatal(n, len(page))
	}
	for _, f := range page {
		if f.Status != 201 || !f.Indexed {
			t.Fatal("metadata lost when publishing scan result")
		}
	}
}

func TestLogDirectoryIndexModelPrefix(t *testing.T) {
	for _, tc := range []struct{ body, want string }{
		{`{"model":"good","input":"long`, "good"},
		{`{"nested":{"model":"other"},"model":"selected","input":`, "selected"},
		{`{"nested":{"model":"other"},"input":`, ""},
		{`{"model":"half`, ""},
		{`{"model":"missingDelimiter"`, ""},
		{`{"model":"wrong"trailing`, ""},
		{`{"model":12,"input":`, ""},
	} {
		if got := requestModel([]byte(tc.body), false); got != tc.want {
			t.Errorf("got %q, want %q", got, tc.want)
		}
	}
	if requestModel([]byte(`{"model":"unverified","input":`), true) != "" {
		t.Fatal("malformed complete body accepted")
	}
}

func TestLogDirectoryIndexTemporaryGrowthAndPublish(t *testing.T) {
	dir := t.TempDir()
	spool := filepath.Join(dir, ".request-log-1234.tmp")
	writeLogFile(t, spool, 12, time.Now())
	idx := DirectoryIndex(dir)
	if err := os.Truncate(spool, 80); err != nil {
		t.Fatal(err)
	}
	if got := idx.Status(); got.Groups[LogTemporary].Bytes != 80 || got.TotalBytes != 80 {
		t.Fatalf("spool growth not reflected: %+v", got)
	}
	final := "v1-responses-2026-12-14T120000-abcdefab.log"
	if err := os.Rename(spool, filepath.Join(dir, final)); err != nil {
		t.Fatal(err)
	}
	idx.publish(final)
	for range 2 {
		status := idx.Status()
		if status.Groups[LogTemporary].Count != 0 || status.Groups[LogRequest].Bytes != 80 || status.TotalBytes != 80 {
			t.Fatalf("publication double-counted temporary bytes: %+v", status)
		}
	}
}
