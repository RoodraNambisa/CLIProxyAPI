package management

import (
	"bytes"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
)

func TestDiskLogsPublishedFilesVisibleOnFirstRead(t *testing.T) {
	h, dir := diskTestHandler(t)
	// A warm large directory normally defers a rescan for ten seconds.
	for i := range 260 {
		diskWrite(t, dir, fmt.Sprintf("other-%03d", i), "x")
	}
	deadline := time.Now().Add(3 * time.Second)
	for diskJSON(t, h.Logs().GetLogsStatus, "/", "").Get("indexing").Bool() {
		if time.Now().After(deadline) {
			t.Fatal("initial walk did not finish")
		}
		time.Sleep(time.Millisecond)
	}
	writer := logging.NewFileRequestLogger(true, dir, "", 0)
	stamp := time.Date(2026, 12, 14, 10, 11, 12, 123456789, time.UTC)
	var size int64
	for i, id := range []string{"01234567", "89abcdef"} {
		kind, status := "request", 200
		if i == 1 {
			writer.SetEnabled(false)
			kind, status = "error", 429
		}
		err := writer.LogRequestWithOptions("/v1/responses?key=url-private", "POST", nil,
			[]byte(`{"model":"demo","api_key":"body-private"}`), status, nil,
			[]byte(`{"message":"sample"}`), nil, nil, nil, nil, nil, true, id, stamp, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		page := diskJSON(t, h.Logs().ListRequestLogs, "/?kind="+kind+"&request_id="+id, "")
		row := page.Get("items.0")
		if page.Get("total").Int() != 1 || row.Get("status").Int() != int64(status) || row.Get("model").String() != "demo" ||
			row.Get("started_at").String() != stamp.Format(time.RFC3339Nano) || row.Get("path").String() != "/v1/responses" {
			t.Fatalf("first read missed publication: %s", page.Raw)
		}
		size += row.Get("bytes").Int()
		detail := diskJSON(t, h.Logs().GetStoredRequestLog, "/", "", "id", row.Get("id").String())
		if detail.Get("parts.#").Int() < 3 {
			t.Fatal(detail.Raw)
		}
		w := diskCall(t, h.Logs().GetRequestLogByID, "/", "", "id", id)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "sample") {
			t.Fatalf("registered file unavailable: %d", w.Code)
		}
	}
	status := diskJSON(t, h.Logs().GetLogsStatus, "/", "")
	if status.Get("total_bytes").Int() != size+260 || status.Get("groups.request.count").Int() != 1 ||
		status.Get("groups.error.count").Int() != 1 || status.Get("groups.temporary.count").Int() != 0 {
		t.Fatal(status.Raw)
	}
	preview := diskJSON(t, h.Logs().PreviewLogPrune, "/", `{"kind":"error","all":true}`)
	if preview.Get("matched_files").Int() != 1 || preview.Get("matched_bytes").Int() != status.Get("groups.error.bytes").Int() {
		t.Fatal(preview.Raw)
	}
}

func TestDiskLogsLargePreviewReuseAndRevalidation(t *testing.T) {
	h, dir := diskTestHandler(t)
	const name = "v1-responses-2026-12-14T120000-abcdeabc.log"
	body := strings.Replace(diskFixture, "hello-世界", strings.Repeat("hello 世界 ", 24000), 1)
	path := diskWrite(t, dir, name, body)
	id := diskJSON(t, h.Logs().ListRequestLogs, "/", "").Get("items.0.id").String()
	for _, query := range []string{"offset=-1", "limit=0", "limit=262145", "offset=invalid"} {
		w := diskCall(t, h.Logs().GetStoredRequestPart, "/?"+query, "", "id", id, "part", "2")
		if w.Code != http.StatusBadRequest || h.logs.previews.get(id) != nil {
			t.Fatalf("invalid range triggered preview load: %s", query)
		}
	}
	detail := diskJSON(t, h.Logs().GetStoredRequestLog, "/", "", "id", id)
	preview := h.logs.previews.get(id)
	if preview == nil || cap(preview.clean) > maxStoredPreviewBytes || bytes.Contains(preview.clean, []byte("-private")) ||
		detail.Get("item.model").String() != "demo-m" || detail.Get("item.status").Int() != 429 {
		t.Fatalf("invalid preview: cached=%t model=%q status=%d", preview != nil, detail.Get("item.model").String(), detail.Get("item.status").Int())
	}
	part := detail.Get("parts.2")
	if part.Get("bytes").Int() < 3*storedPreviewChunk {
		t.Fatal("large request body not retained")
	}
	var combined strings.Builder
	for {
		resp := diskJSON(t, h.Logs().GetStoredRequestPart, "/?offset="+strconv.Itoa(combined.Len()), "", "id", id, "part", part.Get("id").String())
		text := resp.Get("text").String()
		if !utf8.ValidString(text) || len(text) > storedPreviewChunk || h.logs.previews.get(id) != preview {
			t.Fatal("invalid chunk or preview recomputed")
		}
		combined.WriteString(text)
		if !resp.Get("next_offset").Exists() {
			break
		}
		if int(resp.Get("next_offset").Int()) != combined.Len() || len(text) == 0 {
			t.Fatal("offset did not advance on UTF-8 boundary")
		}
	}
	if combined.String() != string(preview.parts[2].text) {
		t.Fatal("chunked response differed from redacted preview")
	}
	old, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(path, path+".tmp"); err != nil {
		t.Fatal(err)
	}
	diskWrite(t, dir, name, strings.Repeat("a", len(body)))
	if err = os.Chtimes(path, old.ModTime(), old.ModTime()); err != nil {
		t.Fatal(err)
	}
	w := diskCall(t, h.Logs().GetStoredRequestPart, "/", "", "id", id, "part", "2")
	if w.Code != http.StatusNotFound && w.Code != http.StatusGone {
		t.Fatal("replaced file was served from cache", w.Code)
	}
}

func TestDiskLogsPreviewBoundedSlotsAndParallelReads(t *testing.T) {
	h, dir := diskTestHandler(t)
	for i := range 3 {
		diskWrite(t, dir, fmt.Sprintf("v1-responses-2026-12-14T12000%d-abcdef01.log", i), diskFixture+strings.Repeat(" ", storedPreviewChunk))
	}
	idx := logging.DirectoryIndex(dir)
	items, total, _ := idx.RequestPage(time.Time{}, "", 3, nil)
	if total != 3 {
		t.Fatal(total)
	}
	var readers sync.WaitGroup
	var results [4]*storedPreview
	for i := range results {
		readers.Go(func() {
			var err error
			results[i], err = h.logs.previews.read(dir, items[0], true)
			if err != nil {
				t.Error(err)
			}
		})
	}
	readers.Wait()
	for _, result := range results {
		if result == nil || result != results[0] {
			t.Fatal("concurrent reads produced multiple previews")
		}
	}
	for _, item := range items[1:] {
		if _, err := h.logs.previews.read(dir, item, true); err != nil {
			t.Fatal(err)
		}
	}
	if h.logs.previews.get(items[0].ID) != nil || h.logs.previews.get(items[1].ID) == nil || h.logs.previews.get(items[2].ID) == nil {
		t.Fatal("preview cache exceeded its slot bound or evicted the wrong entry")
	}
	if err := os.Remove(filepath.Join(dir, items[2].Name)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.logs.previews.read(dir, items[2], true); !os.IsNotExist(err) {
		t.Fatal("removed file still available", err)
	}
}

func TestDiskLogsCompressedRotationCursorMakesProgress(t *testing.T) {
	h, dir := diskTestHandler(t)
	page := diskJSON(t, h.Logs().GetLogs, "/", "")
	for i := 1; i <= mainPageFiles+1; i++ {
		diskWrite(t, dir, fmt.Sprintf("main.log.%d.gz", i), "compressed-private")
	}
	diskWrite(t, dir, "main.log", "latest\n")
	next := func() { page = diskJSON(t, h.Logs().GetLogs, "/?cursor="+page.Get("cursor").String(), "") }
	next()
	if !page.Get("gap").Bool() || page.Get("lines.#").Int() != 0 {
		t.Fatal(page.Raw)
	}
	next()
	if !page.Get("gap").Bool() || page.Get("lines.0").String() != "latest" {
		t.Fatal(page.Raw)
	}
	next()
	if page.Get("gap").Bool() || page.Get("lines.#").Int() != 0 {
		t.Fatal(page.Raw)
	}
}

func TestDiskLogsMainReadBoundaryAndRing(t *testing.T) {
	h, dir := diskTestHandler(t)
	const ts = "[2026-12-14 12:00:00] "
	start := diskJSON(t, h.Logs().GetLogs, "/", "")
	data := ts + "one\n" + strings.Repeat("x", mainLineBytes) + "\n" + ts + "two\n" + ts + "three\n" + ts + "four\n"
	path := diskWrite(t, dir, "main.log", data)
	page := diskJSON(t, h.Logs().GetLogs, "/?cursor="+start.Get("cursor").String()+"&limit=1", "")
	if page.Get("lines.0").String() != ts+"one" || page.Get("gap").Bool() {
		t.Fatal("first incremental line missed")
	}
	var cursor mainLogCursor
	if !h.logs.cursors.decode("main\x00"+dir, page.Get("cursor").String(), &cursor) || cursor.Offset != int64(len(ts)+4) {
		t.Fatal("cursor advanced past read-ahead")
	}
	idx := logging.DirectoryIndex(dir)
	files, _, _ := idx.MainFiles(cursor.Generation)
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	partial := mainLogPage{cursors: &h.logs.cursors, pos: cursor, budget: 32000, limit: 1, incremental: true}
	if partial.consume(file, files[0], cursor.Offset) || partial.pos.Offset != cursor.Offset || len(partial.lines) != 0 || partial.gap {
		t.Fatal("budget boundary committed a partial line")
	}
	partial.budget = mainPageBytes
	if partial.consume(file, files[0], cursor.Offset) || len(partial.lines) != 1 || len(partial.lines[0]) != mainLineBytes || partial.gap {
		t.Fatal("bounded full line was skipped")
	}
	page = diskJSON(t, h.Logs().GetLogs, "/?limit=2", "")
	if page.Get("line-count").Int() != 5 || page.Get("lines.0").String() != ts+"three" || page.Get("lines.1").String() != ts+"four" {
		t.Fatal("tail ring order incorrect")
	}
}

func TestDiskLogsReaderLimits(t *testing.T) {
	h, dir := diskTestHandler(t)
	diskWrite(t, dir, "main.log", "available\n")
	peer, peerDir := diskTestHandler(t)
	diskWrite(t, peerDir, "main.log", "independent\n")
	readers := h.logs.readerSlots()
	for _, slots := range []chan struct{}{readers.main, readers.preview} {
		func() {
			for range cap(slots) {
				slots <- struct{}{}
			}
			defer func() {
				for range cap(slots) {
					<-slots
				}
			}()
			fn := h.Logs().GetLogs
			if slots == readers.preview {
				fn = h.Logs().GetStoredRequestLog
			}
			other := peer.Logs().GetLogs
			expected := http.StatusOK
			if slots == readers.preview {
				other = peer.Logs().GetStoredRequestLog
				expected = http.StatusNotFound
			}
			if w := diskCall(t, other, "/", "", "id", "abcdef12"); w.Code != expected {
				t.Errorf("another handler consumed reader capacity: %d want %d", w.Code, expected)
			}
			if w := diskCall(t, fn, "/", "", "id", "abcdef12"); w.Code != http.StatusTooManyRequests {
				t.Fatal(w.Code)
			}
		}()
	}
	if diskJSON(t, h.Logs().GetLogs, "/", "").Get("lines.0").String() != "available" {
		t.Fatal("reader slots did not recover")
	}
}

func TestDiskLogsPreviewPrefixOmissionAndTruncation(t *testing.T) {
	h, dir := diskTestHandler(t)
	const marker = "=== UNKNOWN ===\nopaque-private\n"
	path := diskWrite(t, dir, "v1-responses-2026-12-14T120000-abcdeabc.log", marker+diskFixture)
	if err := os.Truncate(path, maxStoredPreviewBytes+1000); err != nil {
		t.Fatal(err)
	}
	id := diskJSON(t, h.Logs().ListRequestLogs, "/", "").Get("items.0.id").String()
	detail := diskJSON(t, h.Logs().GetStoredRequestLog, "/", "", "id", id)
	preview := h.logs.previews.get(id)
	if preview == nil || preview.reason != "truncated" || detail.Get("parts.0.label").String() != "SUMMARY" {
		t.Fatal("prefix gap or source truncation was lost")
	}
	var all strings.Builder
	for _, part := range detail.Get("parts").Array() {
		chunk := diskJSON(t, h.Logs().GetStoredRequestPart, "/", "", "id", id, "part", part.Get("id").String())
		if !chunk.Get("truncated").Bool() || chunk.Get("omitted_reason").String() != "truncated" || h.logs.previews.get(id) != preview {
			t.Fatal("truncation or cached preview changed between chunks")
		}
		all.WriteString(chunk.Get("text").String())
	}
	if all.String() != string(preview.clean) || !strings.Contains(all.String(), "[SKIPPED: truncated]") {
		t.Fatal("part boundaries lost explicit omissions")
	}
}

func TestDiskLogsNoUnknownStatusSearchHit(t *testing.T) {
	filter := requestLogFilter{Kind: "all", Query: "0"}
	f := logging.LogFile{Kind: logging.LogRequest, RequestID: "abcdefgh", Timestamp: time.Now()}
	var partial bool
	if filter.matches(f, &partial) || !partial {
		t.Fatal("unknown status matched a numeric query")
	}
	f.Status = 200
	if !filter.matches(f, &partial) {
		t.Fatal("known status missing from numeric query")
	}
}

func TestDiskLogsPreviewExpiryAndAllocationBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cache storedPreviewCache
		cache.put("oversize", &storedPreview{clean: make([]byte, 1, maxStoredPreviewBytes+1)})
		if cache.get("oversize") != nil {
			t.Fatal("counted length instead of allocated capacity")
		}
		entry := &storedPreview{clean: []byte("redacted")}
		cache.put("test", entry)
		time.Sleep(storedPreviewTTL - time.Second)
		if cache.get("test") != entry {
			t.Fatal("premature eviction")
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if cache.get("test") != nil {
			t.Fatal("read extended preview lifetime")
		}
		cache.Lock()
		defer cache.Unlock()
		for _, slot := range cache.slots {
			if slot.preview != nil || slot.timer != nil {
				t.Fatal("idle expiry retained preview")
			}
		}
	})
}
