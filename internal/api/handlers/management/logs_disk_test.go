package management

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/tidwall/gjson"
)

const diskFixture = `=== REQUEST INFO ===
Version: dev
URL: /v1/responses?key=url-private
Method: POST
Timestamp: 2026-12-14T12:00:00Z

=== HEADERS ===
Authorization: Bearer header-private
Cookie: jar-private
Content-Type: application/json

=== REQUEST BODY ===
{"model":"demo-m","input":"hello-世界","api_key":"json-private"}

=== API REQUEST 1 ===
Auth: provider=demo, auth_id=label-private, auth_index=0123456789abcdef

Headers:
Authorization: Bearer upstream-private

Body:
{"model":"upstream","token":"token-private"}

=== RESPONSE ===
Status: 429
Set-Cookie: response-private
Content-Type: application/json

{"error":"slow down","password":"nested-private"}
`

func diskTestHandler(t *testing.T) (*Handler, string) {
	t.Helper()
	dir := t.TempDir()
	cfg := &config.Config{AuthDir: dir, LoggingToFile: true, LogsMaxTotalSizeMB: 12, LogsRetentionDays: 3, ErrorLogsMaxFiles: 7}
	cfg.RequestLogRetention = config.RequestLogRetention{MaxTotalSizeMB: 4, Days: 2}
	h := NewHandlerWithoutConfigFilePath(cfg, nil)
	h.SetLogDirectory(dir)
	t.Cleanup(func() { _ = h.Shutdown(t.Context()) })
	return h, dir
}

func diskWrite(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func diskCall(t *testing.T, fn gin.HandlerFunc, target, body string, params ...string) *httptest.ResponseRecorder {
	t.Helper()
	method := http.MethodGet
	if body != "" {
		method = http.MethodPost
	}
	c, w := newStorageHistoryContext(method, target, []byte(body))
	for i := 0; i < len(params); i += 2 {
		c.Params = append(c.Params, gin.Param{Key: params[i], Value: params[i+1]})
	}
	fn(c)
	if w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("no-store missing on %s", target)
	}
	if strings.Contains(w.Body.String(), "-private") || strings.Contains(w.Header().Get("Content-Disposition"), "-private") {
		t.Fatal("unredacted log output")
	}
	return w
}

func diskJSON(t *testing.T, fn gin.HandlerFunc, target, body string, params ...string) gjson.Result {
	t.Helper()
	w := diskCall(t, fn, target, body, params...)
	if w.Code != 200 || !json.Valid(w.Body.Bytes()) {
		t.Fatalf("%s: %d %s", target, w.Code, w.Body.String())
	}
	return gjson.ParseBytes(w.Body.Bytes())
}

func TestDiskLogsStatusPagingAndMetadata(t *testing.T) {
	h, dir := diskTestHandler(t)
	main := diskWrite(t, dir, "main.log", "run\n")
	diskWrite(t, dir, "main-2026-12-13T01-02-03.111.log", "backup")
	diskWrite(t, dir, "response-body-1234.tmp", "temp")
	diskWrite(t, dir, "unrelated.log", "other")
	for i, id := range []string{"abcdef12", "1234abcd", "fd93eb7f-1301-4127-8d13-507b2c7d62ab"} {
		prefix := ""
		if i == 2 {
			prefix = "error-"
		}
		diskWrite(t, dir, prefix+"v1-responses-2026-12-14T120000-"+id+".log", diskFixture)
	}
	if err := os.Symlink(main, filepath.Join(dir, "v1-responses-2026-12-14T120000-deadbeef.log")); err != nil {
		t.Fatal(err)
	}
	status := diskJSON(t, h.Logs().GetLogsStatus, "/logs/status", "")
	for k, want := range map[string]int64{"main": 2, "error": 1, "request": 2, "other": 1, "temporary": 1} {
		if got := status.Get("groups." + k + ".count").Int(); got != want {
			t.Fatalf("wrong group %s: %s", k, status.Raw)
		}
	}
	if status.Get("mode").String() != "off" || status.Get("request_log").Raw != "false" || status.Get("request_error_log").Raw != "false" || !status.Get("file_logging_enabled").Bool() {
		t.Fatal(status.Raw)
	}
	if status.Get("request_max_total_size_mb").Int() != 4 || strings.Contains(status.Raw, dir) || status.Get("total_bytes").Int() != int64(19+3*len(diskFixture)) {
		t.Fatal(status.Raw)
	}
	page := diskJSON(t, h.Logs().ListRequestLogs, "/logs/requests?limit=1", "")
	if page.Get("total").Int() != 3 || !page.Get("partial").Bool() || page.Get("items.0.indexed").Bool() || strings.Contains(page.Raw, ".log") {
		t.Fatal(page.Raw)
	}
	seen := map[string]bool{page.Get("items.0.id").String(): true}
	cursor := page.Get("next_cursor").String()
	if cursor == "" {
		t.Fatal("missing next cursor")
	}
	if w := diskCall(t, h.Logs().ListRequestLogs, "/?kind=error&cursor="+cursor, ""); w.Code != 400 {
		t.Fatal("cross-filter cursor accepted")
	}
	diskWrite(t, dir, "v1-responses-2026-12-14T120001-abcddcba.log", diskFixture)
	for cursor != "" {
		page = diskJSON(t, h.Logs().ListRequestLogs, "/?limit=1&cursor="+cursor, "")
		id := page.Get("items.0.id").String()
		if id == "" || seen[id] || page.Get("items.0.request_id").String() == "abcddcba" {
			t.Fatalf("unstable page: %s", page.Raw)
		}
		seen[id] = true
		cursor = page.Get("next_cursor").String()
	}
	if len(seen) != 3 {
		t.Fatalf("missing rows: %d", len(seen))
	}
	query := "/?kind=error&model=demo-m&path=/v1/responses&q=DEMO&status=429&auth_index=0123456789abcdef&from=2026-12-12T00:00:00Z&to=2026-12-15T00:00:00Z"
	deadline := time.Now().Add(3 * time.Second)
	for {
		page = diskJSON(t, h.Logs().ListRequestLogs, query, "")
		if page.Get("total").Int() == 1 && page.Get("items.0.indexed").Bool() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(page.Raw)
		}
		time.Sleep(time.Millisecond)
	}
	if page.Get("items.0.model").String() != "demo-m" || page.Get("items.0.status").Int() != 429 || page.Get("items.0.path").String() != "/v1/responses" {
		t.Fatal(page.Raw)
	}
	for _, q := range []string{"limit=0", "kind=x", "status=999", "from=bad", "cursor=garbage", "from=2026-12-14T12:00:00Z&to=2026-12-13T00:00:00Z"} {
		if w := diskCall(t, h.Logs().ListRequestLogs, "/?"+q, ""); w.Code != 400 {
			t.Errorf("accepted %s", q)
		}
	}
}

func TestDiskLogsStoredPartsAndLegacyExports(t *testing.T) {
	h, dir := diskTestHandler(t)
	name := "error-v1-responses-2026-12-14T120000-abcdef12.log"
	path := diskWrite(t, dir, name, diskFixture)
	page := diskJSON(t, h.Logs().ListRequestLogs, "/?request_id=abcdef12", "")
	id := page.Get("items.0.id").String()
	if id == "" || strings.Contains(id, "abcdef12") {
		t.Fatal(page.Raw)
	}
	detail := diskJSON(t, h.Logs().GetStoredRequestLog, "/", "", "id", id)
	if detail.Get("parts.#").Int() != 5 || strings.Contains(detail.Raw, "hello-") {
		t.Fatal(detail.Raw)
	}
	var combined strings.Builder
	for _, part := range detail.Get("parts").Array() {
		offset := 0
		for {
			chunk := diskJSON(t, h.Logs().GetStoredRequestPart, "/?limit=11&offset="+strconv.Itoa(offset), "", "id", id, "part", part.Get("id").String())
			text := chunk.Get("text").String()
			combined.WriteString(text)
			offset += len(text)
			if !chunk.Get("next_offset").Exists() {
				break
			}
			if !chunk.Get("truncated").Bool() || len(text) == 0 || int(chunk.Get("next_offset").Int()) != offset {
				t.Fatal(chunk.Raw)
			}
		}
		if int64(offset) != part.Get("bytes").Int() {
			t.Fatal(part.Raw)
		}
	}
	if strings.Contains(combined.String(), "-private") || !strings.Contains(combined.String(), "hello-世界") {
		t.Fatal("unsafe or incomplete chunks")
	}
	legacyName := diskJSON(t, h.Logs().GetRequestErrorLogs, "/", "").Get("files.0.name").String()
	for _, w := range []*httptest.ResponseRecorder{
		diskCall(t, h.Logs().ExportStoredRequestLog, "/", "", "id", id),
		diskCall(t, h.Logs().GetRequestLogByID, "/?id=abcdef12", ""),
		diskCall(t, h.Logs().DownloadRequestErrorLog, "/", "", "name", name),
		diskCall(t, h.Logs().DownloadRequestErrorLog, "/", "", "name", legacyName),
	} {
		if w.Code != 200 || !strings.Contains(w.Header().Get("Content-Disposition"), "abcdef12.log") || w.Body.String() != combined.String() {
			t.Fatal("inconsistent export", w.Code)
		}
	}
	if w := diskCall(t, h.Logs().GetStoredRequestPart, "/?offset=-1", "", "id", id, "part", "0"); w.Code != 400 {
		t.Fatal("negative offset accepted")
	}
	if w := diskCall(t, h.Logs().GetRequestLogByID, "/", "", "id", "../abcdef12"); w.Code != 400 {
		t.Fatal("path accepted")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	other := diskWrite(t, dir, "not-a-log", "replacement-private")
	if err := os.Symlink(other, path); err != nil {
		t.Fatal(err)
	}
	if w := diskCall(t, h.Logs().ExportStoredRequestLog, "/", "", "id", id); w.Code != 404 && w.Code != 410 {
		t.Fatal("stale ID reopened")
	}
	if w := diskCall(t, h.Logs().DownloadRequestErrorLog, "/", "", "name", name); w.Code != 404 {
		t.Fatal("error symlink reopened")
	}
	if page = diskJSON(t, h.Logs().ListRequestLogs, "/", ""); page.Get("total").Int() != 0 {
		t.Fatal(page.Raw)
	}
}

func TestDiskLogsOversizeAndUnknownInputAreOmitted(t *testing.T) {
	h, dir := diskTestHandler(t)
	diskWrite(t, dir, "v1-responses-2026-12-14T120000-abcdef12.log", "unstructured-private")
	path := diskWrite(t, dir, "v1-responses-2026-12-14T120000-abcdef13.log", "=== REQUEST INFO ===\nURL: /v1/responses\n\n=== REQUEST BODY ===\n{\"api_key\":\"cut-private")
	if err := os.Truncate(path, maxStoredPreviewBytes+100); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"abcdef12", "abcdef13"} {
		w := diskCall(t, h.Logs().GetRequestLogByID, "/?id="+key, "")
		if w.Code != 200 || !strings.Contains(w.Body.String(), "SKIPPED") || w.Body.Len() > 2048 {
			t.Fatal("missing safe omission", w.Code, w.Body.Len())
		}
	}
}

func TestDiskLogsCursorAppendRotationAndRegrowth(t *testing.T) {
	h, dir := diskTestHandler(t)
	const ts = "[2026-12-14 12:00:00] "
	path := diskWrite(t, dir, "main.log", ts+"one\n"+ts+"two\n"+ts+"thr")
	page := diskJSON(t, h.Logs().GetLogs, "/?limit=1", "")
	if page.Get("lines.0").String() != ts+"two" || page.Get("line-count").Int() != 2 || page.Get("cursor").String() == "" {
		t.Fatal(page.Raw)
	}
	appendText := func(path, s string) {
		f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.WriteString(s); err != nil {
			t.Fatal(err)
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	next := func(want string, expectGap bool) {
		t.Helper()
		page = diskJSON(t, h.Logs().GetLogs, "/?cursor="+url.QueryEscape(page.Get("cursor").String())+"&after=9999999999&limit=1", "")
		if page.Get("lines.0").String() != want || page.Get("gap").Bool() != expectGap || page.Get("cursor_reset").Bool() != expectGap || page.Get("lines.#").Int() > 1 {
			t.Fatalf("want %q gap=%t, got %s", want, expectGap, page.Raw)
		}
	}
	next("", false)
	appendText(path, "ee\n"+ts+"four\n")
	next(ts+"three", false)
	next(ts+"four", false)
	appendText(path, ts+"five\n")
	if err := os.Rename(path, filepath.Join(dir, "main-2026-12-14T12-00-00.012.log")); err != nil {
		t.Fatal(err)
	}
	diskWrite(t, dir, "main.log", ts+"six\n")
	next(ts+"five", false)
	next(ts+"six", false)
	next("", false)
	diskWrite(t, dir, "main.log", ts+"regrown-longer-than-before\n")
	next(ts+"regrown-longer-than-before", true)
	diskWrite(t, dir, "main.log", "")
	next("", true)
	appendText(path, ts+"Authorization: Bearer hidden-private\n")
	page = diskJSON(t, h.Logs().GetLogs, "/?cursor="+page.Get("cursor").String(), "")
	if page.Get("lines.#").Int() != 1 {
		t.Fatal(page.Raw)
	}
	if w := diskCall(t, h.Logs().GetLogs, "/?cursor=invalid", ""); w.Code != 400 {
		t.Fatal("accepted invalid cursor")
	}
	old := diskJSON(t, h.Logs().GetLogs, "/?after="+strconv.FormatInt(parseTimestamp(ts), 10), "")
	if old.Get("lines.#").Int() != 0 {
		t.Fatal(old.Raw)
	}
}

func TestDiskLogsPruneVersionAndLegacyShape(t *testing.T) {
	h, dir := diskTestHandler(t)
	kept := []string{
		"main.log", "main-2026-12-14T11-59-01.bad.log", "request-body-1.tmp", "unrelated.log",
		"v1-responses-2026-12-14T120000-abcdef12.log", "error-v1-responses-2026-12-14T120000-abcdef11.log",
	}
	for _, name := range append(kept, "main.log.1", "main-2026-12-14T11-59-00.444.log") {
		diskWrite(t, dir, name, "1234")
	}
	diskWrite(t, dir, "v1-responses-2026-12-14T120000-42.log", diskFixture)
	diskWrite(t, dir, "error-v1-responses-2026-12-14T120000-fd93eb7f-1301-4127-8d13-507b2c7d62ab.log", diskFixture)
	const policy = `{"kind":"request","all":true}`
	preview := diskJSON(t, h.Logs().PreviewLogPrune, "/", policy)
	if preview.Get("matched_files").Int() != 1 || preview.Get("matched_bytes").Int() != int64(len(diskFixture)) {
		t.Fatal(preview.Raw)
	}
	execute := func(kind string) string {
		return fmt.Sprintf(`{"kind":%q,"all":true,"version":%q}`, kind, preview.Get("version").String())
	}
	for _, body := range []string{policy, execute("error")} {
		if w := diskCall(t, h.Logs().PruneLogHistory, "/", body); w.Code != 409 {
			t.Fatal("accepted missing or wrong version", w.Code)
		}
	}
	diskWrite(t, dir, "v1-responses-2026-12-14T120000-aabbccdd.log", diskFixture)
	if w := diskCall(t, h.Logs().PruneLogHistory, "/", execute("request")); w.Code != 409 {
		t.Fatal("stale preview accepted")
	}
	preview = diskJSON(t, h.Logs().PreviewLogPrune, "/", `{"kind":"all","all":true}`)
	if preview.Get("matched_files").Int() != 5 || preview.Get("protected_files").Int() != 1 {
		t.Fatal(preview.Raw)
	}
	result := diskJSON(t, h.Logs().PruneLogHistory, "/", execute("all"))
	if result.Get("removed_files").Int() != 5 || result.Get("removed_bytes").Int() != int64(8+3*len(diskFixture)) || result.Get("failed_files").Int() != 0 {
		t.Fatal(result.Raw)
	}
	for _, name := range kept {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("%s removed: %v", name, err)
		}
	}
	for _, body := range []string{`{"all":true}`, `{"kind":"all"}`, `{"kind":"error","older_than_days":-1}`, `{"kind":"temporary","all":true}`, `{"kind":null,"older_than_days":1}`, `{"kind":"all","all":true}{}`} {
		if w := diskCall(t, h.Logs().PruneLogHistory, "/", body); w.Code != 400 {
			t.Fatalf("accepted %s: %d", body, w.Code)
		}
	}
	path := diskWrite(t, dir, "main.log.2", "1234")
	old := time.Now().Add(-72 * time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	result = diskJSON(t, h.Logs().PruneLogHistory, "/", `{"older_than_days":1}`)
	if result.Get("before.file_count").Int() != 2 || result.Get("after.file_count").Int() != 1 || result.Get("removed_files").Int() != 1 {
		t.Fatal(result.Raw)
	}
}

func TestDiskLogsCommercialAndDisabledHistory(t *testing.T) {
	dir := t.TempDir()
	diskWrite(t, dir, "v1-responses-2026-12-14T120000-1.log", diskFixture)
	diskWrite(t, dir, "main.log", "saved\n")
	for _, tc := range []struct {
		commercial, request, fallback bool
		mode                          string
	}{
		{false, false, false, "off"}, {false, false, true, "errors"}, {false, true, false, "all"}, {true, true, true, "off"},
	} {
		cfg := &config.Config{AuthDir: dir, CommercialMode: tc.commercial}
		cfg.RequestLog = tc.request
		cfg.RequestErrorLog = &tc.fallback
		h := NewHandlerWithoutConfigFilePath(cfg, nil)
		h.SetLogDirectory(dir)
		t.Cleanup(func() { _ = h.Shutdown(t.Context()) })
		changed := *cfg
		changed.CommercialMode = !cfg.CommercialMode
		if err := h.SetConfig(&changed); err != nil {
			t.Fatal(err)
		}
		status := diskJSON(t, h.Logs().GetLogsStatus, "/", "")
		if status.Get("mode").String() != tc.mode || status.Get("commercial_mode").Bool() != tc.commercial || status.Get("request_log").Bool() != tc.request || status.Get("request_error_log").Bool() != tc.fallback {
			t.Fatal(status.Raw)
		}
		if diskJSON(t, h.Logs().ListRequestLogs, "/", "").Get("total").Int() != 1 || diskJSON(t, h.Logs().GetLogs, "/", "").Get("lines.0").String() != "saved" {
			t.Fatal("history inaccessible")
		}
	}
}

func TestDiskLogsAmbiguousRequestIDAndCrossDirectoryCursor(t *testing.T) {
	h, dir := diskTestHandler(t)
	for _, stamp := range []string{"120000", "120001"} {
		diskWrite(t, dir, "v1-responses-2026-12-14T"+stamp+"-0abc1234.log", diskFixture)
	}
	if w := diskCall(t, h.Logs().GetRequestLogByID, "/?id=0abc1234", ""); w.Code != 409 {
		t.Fatal("ambiguous request ID accepted")
	}
	page := diskJSON(t, h.Logs().ListRequestLogs, "/?limit=1", "")
	h.SetLogDirectory(t.TempDir())
	if w := diskCall(t, h.Logs().ListRequestLogs, "/?cursor="+page.Get("next_cursor").String(), ""); w.Code != 400 {
		t.Fatal("cursor moved to another directory")
	}
}

func TestDiskLogsLongLineAndMainPreview(t *testing.T) {
	h, dir := diskTestHandler(t)
	const ts = "[2026-12-14 12:00:00] [abcdef12] [info ] [service.go:123] "
	active := diskWrite(t, dir, "main.log", ts+"ready\n"+strings.Repeat("x", mainLineBytes+1)+"cut-private")
	page := diskJSON(t, h.Logs().GetLogs, "/", "")
	if page.Get("cursor_reset").Bool() || !page.Get("gap").Bool() || page.Get("lines.#").Int() != 1 || page.Get("lines.0").String() != ts+"ready" {
		t.Fatal("oversize line prefix leaked or formatter damaged")
	}
	appendMain := func(s string) {
		t.Helper()
		f, err := os.OpenFile(active, os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.WriteString(s); err != nil {
			t.Fatal(err)
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	appendMain("tail-private\n" + ts + "next\n")
	page = diskJSON(t, h.Logs().GetLogs, "/?cursor="+page.Get("cursor").String(), "")
	if page.Get("lines.#").Int() != 1 || page.Get("lines.0").String() != ts+"next" {
		t.Fatal(page.Raw)
	}
	diskWrite(t, dir, "main.log.1", "old\n")
	preview := diskJSON(t, h.Logs().PreviewLogPrune, "/", `{"kind":"main","all":true}`)
	appendMain(ts + "preview access\n")
	result := diskJSON(t, h.Logs().PruneLogHistory, "/", fmt.Sprintf(`{"kind":"main","all":true,"version":%q}`, preview.Get("version").String()))
	if result.Get("removed_files").Int() != 1 || result.Get("protected_files").Int() != 1 {
		t.Fatal(result.Raw)
	}
}

func TestDiskLogsLegacyFullAndShortExactMatch(t *testing.T) {
	h, dir := diskTestHandler(t)
	const full = "01234567-89ab-4cde-8012-3456789abcde"
	for _, id := range []string{full, full[:8]} {
		diskWrite(t, dir, "v1-responses-2026-12-14T120000-"+id+".log", strings.Replace(diskFixture, "hello-世界", "record-"+id, 1))
	}
	for _, id := range []string{full, full[:8]} {
		w := diskCall(t, h.Logs().GetRequestLogByID, "/?id="+id, "")
		if w.Code != 200 || !strings.Contains(w.Header().Get("Content-Disposition"), id+".log") || !strings.Contains(w.Body.String(), `"record-`+id+`"`) {
			t.Fatal("did not retrieve exact redacted record", id, w.Code)
		}
	}
}

func TestDiskLogsLegacyLookupDuringInitialScan(t *testing.T) {
	const id = "000012345678"
	const regular = "v1-responses-2026-12-14T120000-" + id + ".log"
	const duplicate = "error-2-v1-responses-2026-12-14T120000-" + id + ".log"
	for _, tc := range []struct {
		name  string
		files []string
		want  int
	}{
		{"unique", []string{regular}, http.StatusOK},
		{"duplicate", []string{regular, duplicate}, http.StatusConflict},
		{"missing", nil, http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, dir := diskTestHandler(t)
			// Force the first read to cross the synchronous batch boundary.
			for i := range 520 {
				diskWrite(t, dir, fmt.Sprintf("other-%d", i), "")
			}
			// The UUID's last component can also be a decimal ID.
			diskWrite(t, dir, "v1-responses-2026-12-14T120000-01234567-89ab-4cde-8012-"+id+".log", diskFixture)
			for _, name := range tc.files {
				diskWrite(t, dir, name, diskFixture)
			}
			w := diskCall(t, h.Logs().GetRequestLogByID, "/", "", "id", id)
			if w.Code != tc.want || (w.Code == http.StatusOK) != strings.Contains(w.Body.String(), "hello-世界") {
				t.Fatalf("legacy lookup returned %d, want %d", w.Code, tc.want)
			}
		})
	}
}
