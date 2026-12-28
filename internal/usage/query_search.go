package usage

import (
	"context"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// DetailSearch is compiled once per management query. Names are resolved before
// entering the statistics lock. Only IDs of matches are retained for the scan.
type DetailSearch struct {
	term       string
	ascii      bool
	firstUpper byte
	auths      map[string]struct{}
	callers    map[string]struct{}
	keyAuths   map[string]struct{}
	// WithholdSource checks a matching historical value against the current
	// credential policy. It must not take locks or retain the value.
	WithholdSource func(string) bool `json:"-"`
}

// ExcludeKeySource keeps opaque upstream key values out of historical email
// matching even when a key contains an at-sign or a filename suffix.
func (s *DetailSearch) ExcludeKeySource(index string) {
	if s == nil || index == "" {
		return
	}
	if s.keyAuths == nil {
		s.keyAuths = make(map[string]struct{})
	}
	s.keyAuths[index] = struct{}{}
}

func NewDetailSearch(text string) *DetailSearch {
	text = strings.ToLower(strings.TrimSpace(text))
	if text == "" {
		return nil
	}
	s := &DetailSearch{term: text, ascii: len(text) == utf8.RuneCountInString(text), firstUpper: text[0]}
	if text[0] >= 'a' && text[0] <= 'z' {
		s.firstUpper = text[0] - 'a' + 'A'
	}
	return s
}

// Match uses the same simple lowercase mapping as strings.ToLower without
// allocating a copy of each field. Lowercasing can change UTF-8 width, even
// when the entire normalized term is ASCII (for example İ and K).
func (s *DetailSearch) Match(value string) bool {
	if s == nil || value == "" {
		return false
	}
	if s.ascii {
		// Each ASCII rune needs at least one input byte. Skip impossible
		// starts in identifiers without decoding the entire field.
		first := s.term[0]
		for i := 0; i <= len(value)-len(s.term); i++ {
			b := value[i]
			if b == first || b == s.firstUpper {
				if hasLowerPrefix(value[i+1:], s.term[1:]) {
					return true
				}
			} else if b >= utf8.RuneSelf && hasLowerPrefix(value[i:], s.term) {
				return true
			}
		}
		return false
	}
	if strings.Contains(value, s.term) {
		return true
	}
	if len(value) == utf8.RuneCountInString(value) {
		return false
	}
	for i := range value {
		if hasLowerPrefix(value[i:], s.term) {
			return true
		}
	}
	return false
}

func hasLowerPrefix(value, lower string) bool {
	if strings.HasPrefix(value, lower) {
		return true
	}
	for _, want := range lower {
		if value == "" {
			return false
		}
		got, size := utf8.DecodeRuneInString(value)
		if got != want && unicode.ToLower(got) != want {
			return false
		}
		value = value[size:]
	}
	return true
}

// LegacyRequestRoute decodes the fallback API identifier of records made
// before method and path had dedicated fields. A key is not a route.
func LegacyRequestRoute(api string) (method, path string) {
	if len(api) == 0 || api[0] < 'A' || api[0] > 'Z' {
		return "", ""
	}
	method, path, ok := strings.Cut(api, " ")
	if !ok || !strings.HasPrefix(path, "/") || strings.ContainsAny(path, " \t\r\n?#") {
		return "", ""
	}
	switch method {
	case "GET", "POST", "HEAD", "PUT", "PATCH", "DELETE", "OPTIONS":
		return method, path
	}
	return "", ""
}

// MatchCredential accepts only fields safe to display in a credential picker.
func (s *DetailSearch) MatchCredential(index string, labels ...string) {
	if s == nil || index == "" {
		return
	}
	for _, label := range labels {
		if s.Match(label) {
			if s.auths == nil {
				s.auths = make(map[string]struct{})
			}
			s.auths[index] = struct{}{}
			return
		}
	}
}

func (s *DetailSearch) MatchCaller(api, reference, label string) {
	if s == nil || (!s.Match(reference) && !s.Match(label)) {
		return
	}
	if s.callers == nil {
		s.callers = make(map[string]struct{})
	}
	s.callers[api] = struct{}{}
}

// DisplayableAccountSource allows retained addresses and filenames only.
// A known key account must always be excluded before this format check.
func DisplayableAccountSource(source string) bool {
	if len(source) == 0 || len(source) > 512 || strings.ContainsAny(source, " /\\\r\n\t:") {
		return false
	}
	if len(source) >= 3 && strings.EqualFold(source[:3], "sk-") {
		return false
	}
	if strings.HasSuffix(source, ".json") {
		return true
	}
	local, host, ok := strings.Cut(source, "@")
	return ok && local != "" && strings.Contains(host, ".") && !strings.Contains(host, "@")
}

type detailMatch uint8

const (
	noDetailMatch detailMatch = iota
	recordedDetailMatch
	catalogDetailMatch
)

// Recorded fields take precedence: a catalog change cannot move a row
// that already matches independently of names and fallback exclusions.
func (s *DetailSearch) match(d *RequestDetail, api, model string, callers map[string]string) detailMatch {
	index := strings.TrimSpace(d.AuthIndex)
	if s.Match(d.RequestID) || s.Match(d.ClientRequestID) || s.Match(d.UpstreamRequestID) ||
		s.Match(d.SessionID) || s.Match(d.ParentSessionID) || s.Match(d.ImageAggregation.BatchID) ||
		s.Match(index) || s.Match(model) || s.Match(d.ResponseModel) ||
		s.Match(d.UpstreamTarget) || d.AttemptDetails.MatchesTarget(s.Match) || s.Match(d.RequestPath) || s.Match(d.RequestMethod) || s.Match(d.ClientIP) ||
		s.Match(d.ErrorCode) || s.Match(d.ErrorType) {
		return recordedDetailMatch
	}
	if d.AttemptDetails.MatchesAuth(s.term, s.auths) {
		if len(s.auths) == 0 || d.AttemptDetails.MatchesAuth(s.term, nil) {
			return recordedDetailMatch
		}
		return catalogDetailMatch
	}
	if _, ok := s.callers[api]; ok && !d.APIFallback {
		return catalogDetailMatch
	}
	if _, ok := s.auths[index]; ok {
		return catalogDetailMatch
	}
	if d.RequestPath == "" && callers[api] == "" {
		if method, path := LegacyRequestRoute(api); path != "" && (s.Match(path) || s.Match(method)) {
			return catalogDetailMatch
		}
	}
	if d.SourceIsAccount && d.Source != api && s.Match(d.Source) && callers[strings.TrimSpace(d.Source)] == "" {
		if _, key := s.keyAuths[index]; !key && DisplayableAccountSource(d.Source) &&
			(s.WithholdSource == nil || !s.WithholdSource(d.Source)) {
			return catalogDetailMatch
		}
	}
	return noDetailMatch
}

// Search scans a stable prefix of the time index. Between short batches we
// let pending writes through. A late insertion can re-sort the index, so the
// next batch resumes strictly before the last (timestamp, ID), not an offset.
// The scope records whether reacquisition succeeded after cancellation.
func (lock *detailReadScope) visitSearch(ctx context.Context, q *DetailQuery, high uint64, start, end int, visit func(uint64) bool) error {
	s := lock.stats
	generation, history, offset := s.queries.generation, s.history.generation, s.memory.offsetVersion
	asc := q.SortBy == SortByCreatedAt && q.SortOrder == SortOrderAsc
	for end > start {
		if err := ctx.Err(); err != nil {
			return err
		}
		count := min(end-start, usageQueryBatchSize)
		at, step := end-1, -1
		if asc {
			at, step = start, 1
		}
		for j := 0; j < count; j++ {
			i := at + j*step
			id := s.window.index.byTime[i].ID
			if id <= high && visit(id) {
				return nil
			}
		}
		if count == end-start {
			break
		}
		at += (count - 1) * step
		if lock.stable {
			if asc {
				start = at + 1
			} else {
				end = at
			}
			continue
		}
		last := s.window.index.byTime[at]
		lock.release()
		if err := lockUsageQuery(ctx, s.mu.TryRLock); err != nil {
			return err
		}
		lock.held = true
		if generation != s.queries.generation || history != s.history.generation ||
			offset != s.memory.offsetVersion && (q.SortBy != SortByCreatedAt || q.SortOrder != SortOrderDesc) {
			return ErrDetailSnapshotExpired
		}
		refs := s.window.index.byTime
		if s.window.index.dirty {
			// All rows pending their first sort were inserted after the
			// snapshot boundary. A cancelled sort can invalidate this prefix.
			if s.window.index.sorted == 0 {
				return ErrDetailSnapshotExpired
			}
			refs = refs[:s.window.index.sorted]
		}
		// Compaction and a late insert can cancel each other out at the
		// cursor while moving the lower time bound, even without eviction.
		start, end = indexBounds(refs, q.TimeRange)
		if asc || offset != s.memory.offsetVersion || at >= len(refs) || refs[at].ID != last.ID {
			var found bool
			at, found = slices.BinarySearchFunc(refs, last, detailRefCompare)
			if !found {
				// Prefix eviction reached a row already counted. Mixing the
				// old count with the new window could invent a next page.
				return ErrDetailSnapshotExpired
			}
			if asc {
				at++
			}
			offset = s.memory.offsetVersion
		}
		if asc {
			start = at
		} else {
			end = at
		}
	}
	return ctx.Err()
}

type detailReadScope struct {
	stable bool
	stats  *RequestStatistics
	held   bool
}

func (l *detailReadScope) release() {
	if l.held {
		l.stats.mu.RUnlock()
		l.held = false
	}
}
