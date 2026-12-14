// Package requestcapture implements explicitly activated, in-memory diagnostics.
// Neither an enabled policy nor a previous session starts recording on its own.
package requestcapture

import (
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

const (
	ClientRequest    = "client.request"
	UpstreamRequest  = "upstream.request"
	UpstreamResponse = "upstream.response"
	ClientResponse   = "client.response"

	maxAttempts = 64
	maxEvents   = 200
	maxDocument = 32 << 20
	maxPage     = 256 << 10
)

var (
	ErrConflict  = errors.New("capture_session_exists")
	ErrForbidden = errors.New("capture_access_denied")
	ErrGone      = errors.New("capture_expired")
	ErrInvalid   = errors.New("invalid_capture_options")
	ErrBusy      = errors.New("capture_reader_limit")
)

type Limits struct {
	MemoryMiB int `json:"memory_mib"`
	Records   int `json:"records"`
	RecordKiB int `json:"record_kib"`
	InFlight  int `json:"in_flight"`
}

type Filters struct {
	Outcome        string   `json:"outcome"`
	Paths          []string `json:"paths"`
	ClientModels   []string `json:"client_models"`
	UpstreamModels []string `json:"upstream_models"`
	Credentials    []string `json:"credential_refs"`
	Keys           []string `json:"key_refs"`
}

type Options struct {
	Mode         string   `json:"mode"`
	Duration     int      `json:"duration_seconds"`
	Retention    int      `json:"retention_seconds"`
	Filters      Filters  `json:"filters"`
	Parts        []string `json:"parts"`
	StreamEvents bool     `json:"stream_events"`
	Limits       Limits   `json:"limits"`
}

type SessionInfo struct {
	ID        string     `json:"id"`
	Running   bool       `json:"running"`
	Owned     bool       `json:"owned"`
	Started   time.Time  `json:"started_at"`
	Expires   time.Time  `json:"expires_at"`
	Stopped   *time.Time `json:"stopped_at,omitempty"`
	Mode      string     `json:"mode"`
	Retention int        `json:"retention_seconds"`
	MemoryMiB int        `json:"memory_mib"`
	Records   int        `json:"records"`
	RecordKiB int        `json:"max_record_kib"`
	InFlight  int        `json:"max_in_flight"`
	Retained  int64      `json:"retained_bytes"`
	Active    int        `json:"active"`
	Completed int        `json:"completed"`
	Dropped   int64      `json:"dropped"`
	Truncated int64      `json:"truncated"`
	Version   uint64     `json:"version"`
}

type Summary struct {
	ID         string    `json:"id"`
	RequestID  string    `json:"request_id"`
	Started    time.Time `json:"started_at"`
	Method     string    `json:"method"`
	Path       string    `json:"path"`
	Model      string    `json:"model"`
	Protocol   string    `json:"protocol"`
	Turn       uint64    `json:"turn,omitempty"`
	Status     int       `json:"status"`
	State      string    `json:"state"`
	Duration   int64     `json:"duration_ms"`
	AuthIndex  string    `json:"auth_index,omitempty"`
	Attempts   int       `json:"attempts"`
	Sends      int       `json:"sends"`
	Bytes      int64     `json:"bytes"`
	Truncated  bool      `json:"truncated"`
	Processing bool      `json:"processing"`
	Reason     string    `json:"omitted_reason,omitempty"`
	Error      string    `json:"error,omitempty"`
}

type Attempt struct {
	Control    bool   `json:"control,omitempty"`
	Number     int    `json:"number"`
	Send       int    `json:"send"`
	Model      string `json:"model"`
	AuthIndex  string `json:"auth_index"`
	Provider   string `json:"provider"`
	Transport  string `json:"transport"`
	Status     int    `json:"status"`
	Duration   int64  `json:"duration_ms"`
	FirstByte  int64  `json:"first_byte_ms,omitempty"`
	Error      string `json:"error,omitempty"`
	Code       string `json:"error_code,omitempty"`
	UpstreamID string `json:"upstream_request_id,omitempty"`
	Outcome    string `json:"outcome,omitempty"`
}

type Part struct {
	ID          string `json:"id"`
	Kind        string `json:"kind"`
	Send        int    `json:"send"`
	ContentType string `json:"content_type"`
	Observed    int64  `json:"observed_bytes"`
	Retained    int64  `json:"retained_bytes"`
	Truncated   bool   `json:"truncated"`
	Reason      string `json:"omitted_reason,omitempty"`
	Processing  bool   `json:"processing"`
}

type Event struct {
	Part   string `json:"part_id"`
	Kind   string `json:"kind"`
	Send   int    `json:"send"`
	Seq    int64  `json:"seq"`
	At     int64  `json:"at_ms"`
	Type   string `json:"type"`
	Bytes  int    `json:"bytes"`
	Offset int64  `json:"offset"`
}

type Detail struct {
	Record   Summary   `json:"record"`
	Attempts []Attempt `json:"attempts"`
	Parts    []Part    `json:"parts"`
	Events   []Event   `json:"events"`
}

type Page struct {
	release   func()
	Text      string `json:"text"`
	Next      int64  `json:"next_offset,omitempty"`
	Truncated bool   `json:"truncated"`
	Reason    string `json:"omitted_reason,omitempty"`
}

type Query struct {
	RequestID, Search string
	Failed            bool
	Limit, Offset     int
}

type Result struct {
	Items   []Summary `json:"items"`
	Total   int       `json:"total"`
	Version uint64    `json:"version"`
}

type selection map[string]struct{}

func (m selection) match(s string) bool {
	if len(m) == 0 {
		return true
	}
	_, ok := m[s]
	return ok
}

type policy struct {
	mode, outcome                              string
	limits                                     Limits
	duration, retention                        int
	events                                     bool
	parts, paths, clients, models, creds, keys selection
}

func (p policy) wants(kind string) bool { _, ok := p.parts[kind]; return ok }

func normalize(o Options, c config.RequestCapturePolicy) (policy, error) {
	c = c.Resolved()
	var p policy
	if !c.Enabled() {
		return p, ErrForbidden
	}
	if o.Mode == "" {
		o.Mode = "next"
	}
	if o.Filters.Outcome == "" {
		o.Filters.Outcome = "any"
	}
	if o.Mode != "next" && o.Mode != "continuous" || o.Filters.Outcome != "any" && o.Filters.Outcome != "failed" && o.Filters.Outcome != "retried" {
		return p, ErrInvalid
	}
	if o.Duration == 0 {
		o.Duration = min(300, c.MaxDurationSeconds)
	}
	if o.Retention == 0 {
		o.Retention = min(600, c.MaxRetentionSeconds)
	}
	l := o.Limits
	if l.MemoryMiB == 0 {
		l.MemoryMiB = min(1024, c.MaxMemoryMiB)
	}
	if l.Records == 0 {
		l.Records = min(100, c.MaxRecords)
	}
	if l.RecordKiB == 0 {
		l.RecordKiB = min(c.MaxRecordKiB, l.MemoryMiB*1024)
	}
	if l.InFlight == 0 {
		l.InFlight = c.MaxInFlight
	}
	if o.Duration < 1 || o.Duration > c.MaxDurationSeconds || o.Retention < 1 || o.Retention > c.MaxRetentionSeconds ||
		l.MemoryMiB < 1 || l.MemoryMiB > c.MaxMemoryMiB || l.Records < 1 || l.Records > c.MaxRecords ||
		l.RecordKiB < 0 || o.Limits.RecordKiB > l.MemoryMiB*1024 || c.MaxRecordKiB > 0 && l.RecordKiB > c.MaxRecordKiB ||
		l.InFlight < 0 || c.MaxInFlight > 0 && l.InFlight > c.MaxInFlight || l.InFlight > 100000 {
		return p, ErrInvalid
	}
	p = policy{mode: o.Mode, outcome: o.Filters.Outcome, limits: l, duration: o.Duration, retention: o.Retention, events: o.StreamEvents}
	for _, f := range []struct {
		src []string
		dst *selection
	}{
		{o.Parts, &p.parts}, {o.Filters.Paths, &p.paths}, {o.Filters.ClientModels, &p.clients}, {o.Filters.UpstreamModels, &p.models}, {o.Filters.Credentials, &p.creds}, {o.Filters.Keys, &p.keys},
	} {
		if len(f.src) > 128 {
			return p, ErrInvalid
		}
		if len(f.src) == 0 {
			continue
		}
		m := make(selection, len(f.src))
		for _, v := range f.src {
			if len(v) == 0 || len(v) > 256 || strings.TrimSpace(v) != v || strings.ContainsAny(v, "\r\n\x00") {
				return p, ErrInvalid
			}
			switch f.dst {
			case &p.parts:
				root, suffix, ok := strings.Cut(v, ".headers")
				if !ok {
					root, suffix, ok = strings.Cut(v, ".body")
				}
				if !ok || suffix != "" || root != ClientRequest && root != ClientResponse && root != UpstreamRequest && root != UpstreamResponse {
					return p, ErrInvalid
				}
			case &p.paths:
				if v[0] != '/' || strings.ContainsAny(v, "?#") {
					return p, ErrInvalid
				}
			case &p.keys:
				if _, err := hex.DecodeString(v); len(v) != 32 || err != nil {
					return p, ErrInvalid
				}
				v = strings.ToLower(v)
			}
			m[v] = struct{}{}
		}
		*f.dst = m
	}
	return p, nil
}
