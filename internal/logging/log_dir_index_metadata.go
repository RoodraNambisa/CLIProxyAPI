package logging

import (
	"bytes"
	"encoding/json"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/logpreview"
	"github.com/tidwall/gjson"
)

const (
	metadataHead = 24 << 10
	metadataTail = 8 << 10
)

var (
	indexAPIRequest = regexp.MustCompile(`^=== API REQUEST(?: [0-9]{1,6})? ===$`)
	indexModel      = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/():+-]{0,127}$`)
	indexAuth       = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	indexPath       = regexp.MustCompile(`^/[a-zA-Z0-9._/:-]{0,255}$`)
)

// Only labelled metadata and a complete JSON model field may enter the index.
// Never retain an input slice, a header value, auth_id, label or query string.
func inspectRequestMetadata(root *os.Root, f *LogFile) {
	file, err := f.openChecked(root, os.O_RDONLY)
	if err != nil {
		return
	}
	defer func() { _ = file.Close() }()
	head := make([]byte, min(f.Size, metadataHead))
	if _, err = file.ReadAt(head, 0); err != nil {
		return
	}
	if !bytes.HasPrefix(head, []byte("=== REQUEST INFO ===")) {
		f.inspected = f.Unchanged(file)
		return
	}
	var tail []byte
	if f.Size > int64(len(head)) {
		tail = make([]byte, min(f.Size-int64(len(head)), metadataTail))
		if _, err = file.ReadAt(tail, f.Size-int64(len(tail))); err != nil {
			return
		}
		if int64(len(head)+len(tail)) == f.Size {
			head = append(head, tail...)
			tail = nil
		} else {
			_, tail, _ = bytes.Cut(tail, []byte("\n"))
		}
	}
	if !f.Unchanged(file) {
		return
	}
	f.inspected = true
	parseRequestMetadata(f, head, int64(len(head)) == f.Size, true)
	// If the response already started in the head, the tail is payload.
	if len(tail) > 0 && f.Status == 0 {
		parseRequestMetadata(f, tail, true, false)
	}
}

func parseRequestMetadata(f *LogFile, data []byte, complete, head bool) {
	section := ""
	seenBody := false
	for first := true; len(data) > 0; first = false {
		line, rest, ended := bytes.Cut(data, []byte("\n"))
		if !ended && !complete {
			break
		}
		data = rest
		line = bytes.TrimSuffix(line, []byte("\r"))
		if bytes.HasPrefix(line, []byte("=== ")) {
			section = ""
			switch {
			case head && first && bytes.Equal(line, []byte("=== REQUEST INFO ===")):
				section = "info"
			case head && !seenBody && bytes.Equal(line, []byte("=== REQUEST BODY ===")):
				seenBody = true
				body, _, bounded := bytes.Cut(data, []byte("\n=== "))
				if model := requestModel(body, bounded || complete); indexModel.MatchString(model) && logpreview.Text(model, 128) == model {
					f.Model = strings.Clone(model)
				}
			case indexAPIRequest.Match(line):
				section = "api"
			case bytes.Equal(line, []byte("=== API WEBSOCKET TIMELINE ===")):
				section = "websocket"
			case bytes.Equal(line, []byte("=== RESPONSE ===")):
				section = "response"
			}
			continue
		}
		if len(line) == 0 || bytes.Equal(line, []byte("Headers:")) || bytes.Equal(line, []byte("Body:")) {
			section = ""
			continue
		}
		if len(line) > 2048 || section == "" {
			continue
		}
		key, value, ok := strings.Cut(string(line), ":")
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		switch {
		case section == "info" && key == "Timestamp":
			if stamp, err := time.Parse(time.RFC3339Nano, value); err == nil && !stamp.IsZero() {
				f.StartedAt = stamp.UTC()
			}
		case section == "websocket" && key == "Event" && value == "api.websocket.request":
			section = "api"
		case section == "info" && key == "URL":
			if u, err := url.Parse(value); err == nil && indexPath.MatchString(u.Path) && logpreview.Text(u.Path, 256) == u.Path {
				f.Path = strings.Clone(u.Path)
				f.Indexed = true
			}
		case section == "response":
			if n, err := strconv.Atoi(value); key == "Status" && err == nil && len(value) == 3 && n >= 100 && n <= 599 {
				f.Status = n
				f.Indexed = true
			}
			// The final response body is not another source of metadata.
			f.Indexed = f.Indexed || f.Model != "" || f.AuthIndex != ""
			return
		case (section == "info" || section == "api") && (key == "Auth" || key == "Auth Index" || key == "Auth-Index" || key == "auth_index"):
			if key == "Auth" {
				fields := value
				value = ""
				for field := range strings.SplitSeq(fields, ",") {
					if ref, ok := strings.CutPrefix(strings.TrimSpace(field), "auth_index="); ok {
						value = ref
						break
					}
				}
			}
			if indexAuth.MatchString(value) && logpreview.Text(value, 64) == value {
				f.AuthIndex = strings.Clone(value)
			}
		}
	}
	f.Indexed = f.Indexed || f.Model != "" || f.AuthIndex != ""
}

// Large requests frequently start with a complete top-level model followed
// by a much larger input. Validate the object prefix and a real delimiter;
// a truncated string or a nested model is never an index value.
func requestModel(body []byte, complete bool) string {
	if complete {
		if !json.Valid(body) {
			return ""
		}
		model := gjson.GetBytes(body, "model")
		if model.Type == gjson.String {
			return model.Str
		}
		return ""
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	if first, err := dec.Token(); err != nil || first != json.Delim('{') {
		return ""
	}
	var skip json.RawMessage
	for i := 0; i < 64 && dec.More(); i++ {
		key, err := dec.Token()
		if err != nil {
			return ""
		}
		if key != "model" {
			if err = dec.Decode(&skip); err != nil {
				return ""
			}
			continue
		}
		var model string
		if err = dec.Decode(&model); err != nil {
			return ""
		}
		rest := bytes.TrimSpace(body[dec.InputOffset():])
		if len(rest) > 0 && (rest[0] == ',' || rest[0] == '}') {
			return model
		}
		return ""
	}
	return ""
}

// InspectRequest loads metadata for one selected row without starting a
// directory-wide backfill. A concurrent replacement cannot inherit the result.
func (idx *LogIndex) InspectRequest(f LogFile) LogFile {
	if f.inspected {
		return f
	}
	root, err := openLogRoot(idx.dir)
	if err != nil {
		return f
	}
	defer func() { _ = root.Close() }()
	return idx.inspect(root, f)
}

func (idx *LogIndex) inspect(root *os.Root, f LogFile) LogFile {
	inspectRequestMetadata(root, &f)
	idx.mu.Lock()
	if p := idx.byID[f.ID]; p != nil && !p.inspected && f.inspected {
		*p = f
		idx.pending--
	}
	idx.mu.Unlock()
	return f
}

// StartMetadataIndex schedules a bounded, rate-limited historical backfill
// only when a query needs metadata that filenames do not provide.
func (idx *LogIndex) StartMetadataIndex() {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.scanning {
		idx.needMetadata = true
		return
	}
	if idx.backfilling || idx.pending == 0 || idx.ctx.Err() != nil {
		return
	}
	select {
	case logIndexes.backfills <- struct{}{}:
	default:
		return
	}
	idx.backfilling = true
	ids := make([]string, 0, idx.pending)
	for i := len(idx.requests) - 1; i >= 0; i-- {
		if !idx.requests[i].inspected {
			ids = append(ids, idx.requests[i].ID)
		}
	}
	go func() {
		defer func() {
			idx.mu.Lock()
			idx.backfilling = false
			idx.mu.Unlock()
			<-logIndexes.backfills
		}()
		root, err := openLogRoot(idx.dir)
		if err != nil {
			return
		}
		defer func() { _ = root.Close() }()
		tick := time.NewTicker(25 * time.Millisecond)
		defer tick.Stop()
		for i, id := range ids {
			if idx.ctx.Err() != nil {
				return
			}
			if i > 0 && i%16 == 0 {
				select {
				case <-idx.ctx.Done():
					return
				case <-tick.C:
				}
			}
			f, ok := idx.Request(id)
			if !ok || f.inspected {
				continue
			}
			idx.inspect(root, f)
		}
	}()
}
