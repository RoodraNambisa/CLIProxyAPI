package logpreview

import (
	"bytes"
	"math"
	"unsafe"
)

const (
	workspaceLimit = "workspace_limit"
	unbounded      = math.MaxInt64
)

// One budget follows a complete message, including all its events and embedded
// documents. Charge backing capacities before allocation, even on growth. Never
// rely on the GC collecting old arrays or refund discarded replacements.
type workspace struct {
	left         int64
	scannerReady bool

	// A decoded string may contain the next document. Siblings can share
	// storage, but a child must not overwrite its parent's input.
	decoded [maxEmbedded + 1][]byte
	keyBuf  [maxEmbedded + 1][]keyEntry
}

func (w *workspace) take(n int64) bool {
	if w.left == unbounded {
		return true
	}
	if n < 0 || n > w.left {
		w.left = -1
		return false
	}
	w.left -= n
	return true
}

func (w *workspace) bytes(n int) []byte {
	if !w.take(int64(n)) {
		return nil
	}
	return make([]byte, n)
}

// Most edits use one of three immutable values. Share their slice headers as
// well as their contents, and charge a header for every custom replacement.
type replacement struct{ value []byte }

var (
	emptyValue  = &replacement{}
	maskValue   = &replacement{mask}
	quotedValue = &replacement{quotedMask}
)

func (w *workspace) replacement(value []byte) *replacement {
	switch {
	case len(value) == 0:
		return emptyValue
	case bytes.Equal(value, mask):
		return maskValue
	case bytes.Equal(value, quotedMask):
		return quotedValue
	}
	if !w.take(int64(unsafe.Sizeof(replacement{}))) {
		return nil
	}
	return &replacement{value}
}

// grow is used only for parser-limited arrays. Specify the new capacity
// explicitly instead of depending on the runtime's append growth policy.
func grow[T any](w *workspace, buf []T, need, limit int) ([]T, bool) {
	if need <= cap(buf) {
		return buf, true
	}
	next := larger(w, buf, need, limit)
	if next == nil {
		return buf, false
	}
	return next, true
}

func larger[T any](w *workspace, buf []T, need, limit int) []T {
	var item T
	width := int64(unsafe.Sizeof(item))
	size := max(need, min(limit, 2*cap(buf)))
	if int64(size) > w.left/width {
		size = need
	}
	if !w.take(int64(size) * width) {
		return nil
	}
	next := make([]T, len(buf), size)
	copy(next, buf)
	return next
}
