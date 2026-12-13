package util

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"sync"

	"github.com/gin-gonic/gin"
)

// RegisterRequestBodyLogPolicy skips parsing large HTTP bodies that cannot
// contain the diagnostic key. A JSON key made of ASCII letters and underscores
// is either literal or uses Unicode escapes. Even an absent key must clear any
// previous policy on this context.
func RegisterRequestBodyLogPolicy(c *gin.Context, body []byte) *PromptCacheLogRedactor {
	if len(body) >= 1024 && !bytes.Contains(body, []byte("prompt_cache_key")) && !bytes.Contains(body, []byte(`\u`)) {
		body = nil
	}
	return RegisterPromptCacheLogPolicy(c, body)
}

// BufferedRequestBody owns bytes already consumed by ingress middleware. Only
// the actual request reader can transfer them, so replacements, wrappers and
// partial reads by other middleware are respected.
type BufferedRequestBody struct {
	mu   sync.Mutex
	data []byte
}

// NewBufferedRequestBody takes exclusive ownership of data.
func NewBufferedRequestBody(data []byte) *BufferedRequestBody {
	return &BufferedRequestBody{data: data}
}

func (b *BufferedRequestBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.data) == 0 {
		b.data = nil
		return 0, io.EOF
	}
	n := copy(p, b.data)
	b.data = b.data[n:]
	if len(b.data) == 0 {
		b.data = nil
	}
	return n, nil
}

func (b *BufferedRequestBody) Close() error {
	b.take()
	return nil
}

func (b *BufferedRequestBody) take() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	data := b.data
	b.data = nil
	return data
}

// ReadRequestBody consumes the remaining bytes. Content-Length is a hint only.
// The caller owns closing the reader and applying any required wire limit.
func ReadRequestBody(reader io.Reader, contentLength int64) ([]byte, error) {
	if reader == nil {
		return nil, errors.New("cannot read nil body")
	}
	return readRequestBytes(reader, contentLength, 0)
}

// readRequestBytes trusts large length hints only as data arrives. A fixed
// initial bound and staged growth keep short or stalled uploads inexpensive.
// Unknown-length reads are joined only after EOF, never on a read error.
func readRequestBytes(reader io.Reader, hint, limit int64) ([]byte, error) {
	if buffered, ok := reader.(*BufferedRequestBody); ok {
		body := buffered.take()
		if limit > 0 && int64(len(body)) > limit {
			return nil, &http.MaxBytesError{Limit: limit}
		}
		return body, nil
	}
	const (
		first  = 64 << 10
		growth = 16
		// Larger uploads still work, but use the unknown-length path.
		maxHint = 256 << 20
	)
	if limit > 0 && hint > limit {
		hint = limit
	}
	if hint > maxHint {
		hint = 0
	}
	size := 512
	if hint > 0 {
		// Work backwards to avoid almost doubling allocations for sizes
		// just above a growth boundary.
		size = int(hint)
		for size > first {
			size = (size + growth - 1) / growth
		}
	}
	chunks := make([][]byte, 0, 4)
	total := 0
	buf := make([]byte, 0, size)
	for {
		dst := buf[len(buf):cap(buf)]
		if limit > 0 && int64(len(dst)) > limit-int64(total) {
			dst = dst[:limit-int64(total)+1]
		}
		n, err := reader.Read(dst)
		if err != nil && err != io.EOF {
			return nil, err
		}
		total += n
		if limit > 0 && int64(total) > limit {
			return nil, &http.MaxBytesError{Limit: limit}
		}
		buf = buf[:len(buf)+n]
		if err == io.EOF {
			break
		}
		if len(buf) < cap(buf) {
			continue
		}
		if int64(total) < hint {
			grown := make([]byte, len(buf), min(hint, int64(total)*growth))
			copy(grown, buf)
			buf = grown
			continue
		}
		chunks = append(chunks, buf)
		// Use larger chunks only once a long upload is underway.
		size = min(max(size*3, 512), 1<<20)
		if total < 1<<20 {
			size = min(size, 512<<10)
		}
		if int64(total) == hint {
			// Probe for EOF, late errors or an understated length.
			size = 1
		}
		if limit > 0 {
			size = int(min(int64(size), limit-int64(total)+1))
		}
		buf = make([]byte, 0, size)
	}
	switch {
	case len(chunks) == 0:
		if cap(buf) > 512 && len(buf) < cap(buf)/2 {
			return bytes.Clone(buf), nil
		}
		return buf, nil
	case len(chunks) == 1 && len(buf) == 0:
		return chunks[0], nil
	}
	body := make([]byte, 0, total)
	for _, chunk := range chunks {
		body = append(body, chunk...)
	}
	return append(body, buf...), nil
}
