package management

import (
	"bufio"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logpreview"
)

const (
	mainPageBytes = 2 << 20
	mainPageLines = 10000
	mainPageFiles = 64
	mainLineBytes = 256 << 10
)

var mainLogReaders = make(chan struct{}, 4)

type mainLogCursor struct {
	Generation string `json:"g"`
	Offset     int64  `json:"o"`
	Anchor     string `json:"a,omitempty"`
	Latest     int64  `json:"t"`
	Skipping   bool   `json:"s,omitempty"`
}

type mainLogPage struct {
	cursors                   *logCursorSigner
	pos                       mainLogCursor
	lines                     []string
	limit, total, oldest      int
	cutoff                    int64
	budget                    int64
	incremental, include, gap bool
	reset                     bool
}

// GetLogs supports old timestamp clients and byte-accurate consumers. On the
// first read limit means tail, on subsequent reads it means the next N lines.
func (h *LogEndpoints) GetLogs(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	dir := h.directory(cfg)
	if strings.TrimSpace(dir) == "" {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "log directory unavailable"})
		return
	}
	limit, err := parseLimit(c.Query("limit"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid limit"})
		return
	}
	if limit == 0 || limit > mainPageLines {
		limit = mainPageLines
	}
	page := mainLogPage{cursors: &h.cursors, lines: make([]string, 0, min(limit, 256)), limit: limit, budget: mainPageBytes}
	scope := "main\x00" + dir
	if raw := c.Query("cursor"); raw != "" {
		if !h.cursors.decode(scope, raw, &page.pos) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid log cursor", "gap": true})
			return
		}
		page.incremental = true
	} else {
		page.cutoff = parseCutoff(c.Query("after"))
		page.pos.Latest = page.cutoff
	}
	select {
	case mainLogReaders <- struct{}{}:
		defer func() { <-mainLogReaders }()
	default:
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "main log busy"})
		return
	}
	idx := logging.DirectoryIndex(dir)
	files, indexing, partial := idx.MainFiles(page.pos.Generation)
	if !cfg.LoggingToFile && len(files) == 0 && !indexing && !page.incremental {
		c.JSON(http.StatusBadRequest, gin.H{"error": "logging to file disabled"})
		return
	}
	start, offset := page.start(files, indexing)
	for i := start; i < len(files) && i-start < mainPageFiles && page.budget > 0; i++ {
		if c.Request.Context().Err() != nil {
			return
		}
		f := files[i]
		if strings.HasSuffix(f.Name, ".gz") {
			// The active writer does not compress; never interpret binary as lines.
			page.gap = true
			page.pos = mainLogCursor{Generation: f.Generation(), Offset: f.Size, Latest: page.pos.Latest}
			offset = 0
			continue
		}
		file, openErr := logging.OpenLogFile(dir, f)
		if openErr != nil {
			if os.IsNotExist(openErr) {
				page.gap = true
				break
			}
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to open main log"})
			return
		}
		more := page.consume(file, f, offset)
		_ = file.Close()
		if !more {
			break
		}
		offset = 0
	}
	if page.oldest != 0 {
		page.lines = slices.Concat(page.lines[page.oldest:], page.lines[:page.oldest])
	}
	for i, s := range page.lines {
		if i%128 == 0 && c.Request.Context().Err() != nil {
			return
		}
		page.lines[i] = cleanMainLine(s)
	}
	out := gin.H{"lines": page.lines, "line-count": page.total, "latest-timestamp": page.pos.Latest, "cursor": h.cursors.encode(scope, page.pos)}
	if page.gap || partial {
		out["gap"] = true
	}
	if page.reset {
		out["cursor_reset"] = true
	}
	if indexing {
		out["indexing"] = true
	}
	c.JSON(http.StatusOK, out)
}

func (p *mainLogPage) start(files []logging.LogFile, indexing bool) (int, int64) {
	if p.incremental {
		if p.pos.Generation == "" {
			return 0, 0
		}
		for i, f := range files {
			if f.Generation() == p.pos.Generation {
				if strings.HasSuffix(f.Name, ".gz") && p.pos.Offset == f.Size {
					return i + 1, 0
				}
				return i, p.pos.Offset
			}
		}
		if indexing {
			return len(files), 0
		}
		// A removed generation can no longer be resumed. Do not silently jump
		// to EOF or replay unrelated history.
		p.gap, p.reset = true, true
		p.pos = mainLogCursor{Latest: p.pos.Latest}
		return max(0, len(files)-1), 0
	}
	remaining := p.budget
	first := max(len(files)-mainPageFiles, 0)
	for i := len(files) - 1; i >= first; i-- {
		if files[i].Size > remaining {
			p.gap = true
			return i, files[i].Size - remaining
		}
		remaining -= files[i].Size
	}
	p.gap = first > 0
	return first, 0
}

// The content anchor detects in-place truncation followed by regrowth between
// polls, even when inode, length and the timestamp of the last line coincide.
func (p *mainLogPage) mainAnchor(file *os.File, offset int64) string {
	if offset == 0 {
		return ""
	}
	var anchor [128]byte
	n := min(offset, int64(len(anchor)))
	if _, err := file.ReadAt(anchor[:n], offset-n); err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(p.cursors.digest("anchor", anchor[:n]))
}

func (p *mainLogPage) consume(file *os.File, f logging.LogFile, offset int64) bool {
	if p.incremental && p.pos.Generation == f.Generation() {
		if offset > f.Size || offset > 0 && (p.pos.Anchor == "" || p.pos.Anchor != p.mainAnchor(file, offset)) {
			p.gap, p.reset = true, true
			p.pos.Skipping = false
			offset = 0
		}
	} else {
		p.pos.Skipping = false
		if offset > 0 {
			var prev [1]byte
			_, err := file.ReadAt(prev[:], offset-1)
			p.pos.Skipping = err != nil || prev[0] != '\n'
		}
	}
	p.pos.Generation = f.Generation()
	defer func() {
		p.pos.Offset = offset
		p.pos.Anchor = p.mainAnchor(file, offset)
	}()
	remaining := min(p.budget, f.Size-offset)
	if remaining == 0 {
		return offset == f.Size
	}
	// Read only as far as the requested increment, with bounded read-ahead.
	// Never advance the cursor into an unfinished line unless skipping it.
	reader := bufio.NewReaderSize(io.NewSectionReader(file, offset, remaining), int(min(remaining, 32<<10)))
	var pending []byte
	for {
		chunk, err := reader.ReadSlice('\n')
		p.budget -= int64(len(chunk))
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) && !errors.Is(err, io.EOF) {
			p.gap = true
			return false
		}
		n := int64(len(pending) + len(chunk))
		if n == 0 {
			return offset == f.Size
		}
		if err == nil {
			chunk = chunk[:len(chunk)-1]
		}
		if p.pos.Skipping || len(pending)+len(chunk) > mainLineBytes {
			p.gap = true
			p.pos.Skipping = err != nil
			offset += n
			pending = nil
			if errors.Is(err, io.EOF) {
				return offset == f.Size
			}
			continue
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			pending = append(pending, chunk...)
			continue
		}
		if errors.Is(err, io.EOF) {
			if offset+n == f.Size && f.Name != defaultLogFileName {
				// A rotated file will never finish a trailing partial line.
				p.gap = true
				offset += n
				return true
			}
			return false
		}
		if len(pending) != 0 {
			chunk = append(pending, chunk...)
			pending = nil
		}
		offset += n
		p.addLine(strings.TrimSuffix(string(chunk), "\r"))
		if p.incremental && len(p.lines) >= p.limit {
			return false
		}
	}
}

func (p *mainLogPage) addLine(line string) {
	p.total++
	ts := parseTimestamp(line)
	p.pos.Latest = max(ts, p.pos.Latest)
	if ts > 0 {
		p.include = ts > p.cutoff
	}
	if p.cutoff != 0 && !p.include {
		return
	}
	if len(p.lines) < p.limit {
		p.lines = append(p.lines, line)
		return
	}
	p.lines[p.oldest] = line
	p.oldest = (p.oldest + 1) % p.limit
}

// A bracketed logrus timestamp is not a JSON array. Preserve only the
// formatter's fixed preamble before inspecting the complete message.
var mainLogPrefix = regexp.MustCompile(`^\[[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\] (?:\[(?:[0-9a-fA-F-]{8,36}|panic|fatal|error|warn |info |debug|trace)\] )*(?:\[[a-zA-Z0-9_.-]{1,96}\.go:[0-9]+\] )?`)

func cleanMainLine(line string) string {
	prefix := mainLogPrefix.FindString(line)
	return prefix + logpreview.Text(line[len(prefix):], mainLineBytes)
}
