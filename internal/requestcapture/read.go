package requestcapture

import (
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

func (r *Record) summary(now time.Time) Summary {
	info := r.info
	if !r.closed.Load() {
		info.Duration = max(0, now.Sub(info.Started).Milliseconds())
	}
	for _, p := range r.parts {
		if p.info.Processing {
			info.Processing = true
			break
		}
	}
	return info
}

func (r *Record) matches(q Query, now time.Time) (Summary, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dead {
		return Summary{}, false
	}
	v := r.summary(now)
	if q.Failed && v.State != "failed" {
		return Summary{}, false
	}
	if q.Search != "" {
		for _, x := range []string{v.RequestID, v.Path, v.Model, v.AuthIndex, v.Method, v.Protocol, v.State} {
			if strings.Contains(strings.ToLower(x), q.Search) {
				return v, true
			}
		}
		return Summary{}, false
	}
	return v, true
}

func (s *Session) List(q Query) (Result, error) {
	if q.Limit == 0 {
		q.Limit = 50
	}
	if q.Limit < 1 || q.Limit > 200 || q.Offset < 0 || len(q.Search) > 256 || len(q.RequestID) > 256 {
		return Result{}, ErrInvalid
	}
	q.Search = strings.ToLower(strings.TrimSpace(q.Search))
	s.mu.Lock()
	if s.dead {
		s.mu.Unlock()
		return Result{}, ErrGone
	}
	now := time.Now()
	res := Result{Items: make([]Summary, 0, q.Limit), Version: s.version.Load()}
	// Copy handles only. No redaction or filtering under the admission lock.
	n := len(s.byID)
	if q.RequestID != "" {
		n = len(s.byRequest[q.RequestID])
	}
	fast := q.Search == "" && !q.Failed && q.RequestID == ""
	if fast {
		n = min(n, q.Limit)
	}
	records := make([]*Record, 0, n)
	add := func(r *Record) {
		if !r.visible || !r.until.IsZero() && !now.Before(r.until) {
			return
		}
		if fast {
			res.Total++
			if res.Total <= q.Offset || len(records) >= q.Limit {
				return
			}
		}
		records = append(records, r)
	}
	if q.RequestID != "" {
		for r := range s.byRequest[q.RequestID] {
			add(r)
		}
	} else {
		for e := s.order.Front(); e != nil; e = e.Next() {
			add(e.Value.(*Record))
		}
	}
	s.mu.Unlock()
	if q.RequestID != "" {
		sort.Slice(records, func(i, j int) bool {
			a, b := records[i].id, records[j].id
			return len(a) > len(b) || len(a) == len(b) && a > b
		})
	}
	for _, r := range records {
		v, ok := r.matches(q, now)
		if !ok {
			continue
		}
		if !fast {
			res.Total++
			if res.Total <= q.Offset || len(res.Items) >= q.Limit {
				continue
			}
		}
		res.Items = append(res.Items, v)
	}
	return res, nil
}

func (s *Session) lookup(id string) *Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.byID[id]
	if r == nil || !r.visible || !r.until.IsZero() && !time.Now().Before(r.until) {
		return nil
	}
	return r
}

func (s *Session) Detail(id string) (Detail, error) {
	r := s.lookup(id)
	if r == nil {
		return Detail{}, ErrGone
	}
	r.mu.Lock()
	if r.dead {
		r.mu.Unlock()
		return Detail{}, ErrGone
	}
	now := time.Now()
	d := Detail{Record: r.summary(now), Attempts: make([]Attempt, 0, len(r.attempts)), Parts: make([]Part, 0, len(r.parts)), Events: append([]Event{}, r.events...)}
	for _, e := range r.attempts {
		a := e.attempt
		if !e.ended {
			a.Duration = max(0, now.Sub(e.started).Milliseconds())
		}
		d.Attempts = append(d.Attempts, a)
	}
	for _, p := range r.parts {
		d.Parts = append(d.Parts, p.info)
	}
	r.mu.Unlock()
	slices.SortFunc(d.Events, func(a, b Event) int { return int(a.Seq - b.Seq) })
	return d, nil
}

// Release returns the buffer reservation once the page has been consumed.
// The caller must not retain its text after this call.
func (p *Page) Release() {
	if p.release != nil {
		p.release()
	}
	p.Text = ""
}

// reservePage accounts for the copied text and JSON encoding, including
// escaped bytes, before allocation. A short page leaves room for concurrent
// readers. A read cannot trigger eviction or displace another capture.
func (s *Session) reservePage(n int) (int, func()) {
	const encodingFactor = 20
	const overhead = 1024
	for {
		used := s.store.budget.Load()
		free := s.limit - used
		count := min(int64(n), (min(s.limit/4, free)-overhead)/encodingFactor)
		if count < min(4, int64(n)) {
			return 0, nil
		}
		charge := overhead + count*encodingFactor
		if s.store.budget.CompareAndSwap(used, used+charge) {
			return int(count), sync.OnceFunc(func() { s.release(charge) })
		}
	}
}

// Read returns at most one bounded UTF-8 page. Release each successful read.
// No stored slice escapes.
// A download can cap the read at the length observed in its initial snapshot.
func (s *Session) Read(id, partID string, offset int64, limit int) (Page, error) {
	if offset < 0 || limit < 4 || limit > maxPage {
		return Page{}, ErrInvalid
	}
	r := s.lookup(id)
	if r == nil {
		return Page{}, ErrGone
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dead {
		return Page{}, ErrGone
	}
	for _, p := range r.parts {
		if p.info.ID != partID {
			continue
		}
		if offset > p.info.Retained {
			return Page{}, ErrInvalid
		}
		page := Page{Truncated: p.info.Truncated, Reason: p.info.Reason}
		if offset == p.info.Retained {
			return page, nil
		}
		start := sort.Search(len(p.blocks), func(i int) bool { return p.blocks[i].offset > offset }) - 1
		if start < 0 {
			return Page{}, ErrGone
		}
		limit, page.release = s.reservePage(int(min(int64(limit), p.info.Retained-offset)))
		if page.release == nil {
			return Page{}, ErrBusy
		}
		var buf strings.Builder
		buf.Grow(limit)
		for _, b := range p.blocks[start:] {
			data := b.data[offset-b.offset:]
			if len(data) > 0 && !utf8.RuneStart(data[0]) {
				page.Release()
				return Page{}, ErrInvalid
			}
			n := min(len(data), limit-buf.Len())
			for n > 0 && n < len(data) && !utf8.RuneStart(data[n]) {
				n--
			}
			buf.Write(data[:n])
			offset += int64(n)
			if n < len(data) || buf.Len() == limit {
				break
			}
		}
		page.Text = buf.String()
		if offset < p.info.Retained {
			page.Next = offset
		}
		return page, nil
	}
	return Page{}, ErrGone
}
