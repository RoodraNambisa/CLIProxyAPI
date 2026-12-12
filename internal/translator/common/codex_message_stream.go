package common

import (
	"hash/maphash"
	"strings"

	"github.com/tidwall/gjson"
)

// CodexMessageText is a newly observed fragment, including any suffix recovered
// from a final snapshot. First identifies a message boundary, not a content part.
type CodexMessageText struct {
	Text              string
	First, Commentary bool
}

// CodexMessageStream is owned by one translation. Normal deltas stream immediately.
// Only overlapping messages and deltas that precede their phase carry pending text.
type CodexMessageStream struct {
	byID     map[string]*codexMessage
	byIndex  map[int64]*codexMessage
	messages []*codexMessage
	open     map[*codexMessage]struct{}
	active   *codexMessage
	queued   []*codexMessage
}

type codexMessage struct {
	id                                       string
	index                                    int64
	known, commentary, started, done, queued bool
	first                                    codexTextPart
	extra                                    map[int64]*codexTextPart
	pending                                  strings.Builder
}

// Keep a fingerprint instead of retaining every token until the final snapshot.
type codexTextPart struct {
	digest            maphash.Hash
	size              int
	lastSequence      int64
	sequenced, closed bool
}

func (p *codexTextPart) take(text string, snapshot bool, seq gjson.Result) string {
	if snapshot {
		p.closed = true
		if len(text) <= p.size {
			return ""
		}
		if p.size > 0 && maphash.String(p.digest.Seed(), text[:p.size]) != p.digest.Sum64() {
			return ""
		}
		text = text[p.size:]
	} else {
		if p.closed {
			return ""
		}
		if seq.Type == gjson.Number {
			if p.sequenced && seq.Int() <= p.lastSequence {
				return ""
			}
			p.lastSequence, p.sequenced = seq.Int(), true
		}
	}
	if text != "" {
		_, _ = p.digest.WriteString(text)
		p.size += len(text)
	}
	return text
}

// CodexPartText reads text and refusals without treating tool arguments as text.
func CodexPartText(part gjson.Result) string {
	switch part.Get("type").Str {
	case "output_text":
		return part.Get("text").Str
	case "refusal":
		return part.Get("refusal").Str
	}
	return ""
}

func (s *CodexMessageStream) message(id string, index int64, added bool) *codexMessage {
	var m *codexMessage
	if id != "" {
		m = s.byID[id]
	}
	if m == nil && index >= 0 {
		if candidate := s.byIndex[index]; candidate != nil && (id == "" || candidate.id == "" || candidate.id == id) {
			m = candidate
		}
	}
	// Missing keys are safe to infer only when there is one compatible open item.
	if m == nil && len(s.open) == 1 && !added {
		for candidate := range s.open {
			if (id == "" || candidate.id == "") && (index < 0 || candidate.index < 0) {
				m = candidate
			}
		}
	}
	if m == nil {
		m = &codexMessage{index: -1}
		if s.open == nil {
			s.open = make(map[*codexMessage]struct{})
		}
		s.open[m] = struct{}{}
		s.messages = append(s.messages, m)
	}
	if id != "" && m.id == "" {
		if s.byID == nil {
			s.byID = make(map[string]*codexMessage)
		}
		m.id = strings.Clone(id)
		s.byID[m.id] = m
	}
	if index >= 0 && m.index < 0 {
		if s.byIndex == nil {
			s.byIndex = make(map[int64]*codexMessage)
		}
		m.index = index
		s.byIndex[index] = m
	}
	return m
}

func (s *CodexMessageStream) deliver(m *codexMessage, text string, emit func(CodexMessageText)) {
	if !m.known || !m.commentary && s.active != nil && s.active != m {
		m.pending.WriteString(text)
		if m.known && !m.queued && m.pending.Len() > 0 {
			m.queued = true
			s.queued = append(s.queued, m)
		}
		return
	}
	if m.pending.Len() > 0 {
		m.pending.WriteString(text)
		text = m.pending.String()
		m.pending.Reset()
	}
	if text == "" {
		return
	}
	if !m.commentary && !m.done {
		s.active = m
	}
	emit(CodexMessageText{Text: text, First: !m.started, Commentary: m.commentary})
	m.started = true
}

func (s *CodexMessageStream) closeMessage(m *codexMessage, emit func(CodexMessageText)) {
	m.known = true
	s.deliver(m, "", emit)
	m.done = true
	delete(s.open, m)
	if s.active == m {
		s.active = nil
	}
	for s.active == nil && len(s.queued) > 0 {
		next := s.queued[0]
		s.queued[0] = nil
		s.queued = s.queued[1:]
		next.queued = false
		s.deliver(next, "", emit)
	}
}

func (s *CodexMessageStream) text(m *codexMessage, index int64, value string, snapshot bool, seq gjson.Result, emit func(CodexMessageText)) {
	part := &m.first
	if index > 0 {
		if m.extra == nil {
			m.extra = make(map[int64]*codexTextPart)
		}
		if m.extra[index] == nil {
			m.extra[index] = &codexTextPart{}
		}
		part = m.extra[index]
	}
	if delta := part.take(value, snapshot, seq); delta != "" {
		s.deliver(m, delta, emit)
	}
}

func (s *CodexMessageStream) snapshot(m *codexMessage, item gjson.Result, emit func(CodexMessageText)) {
	if phase := item.Get("phase").Str; phase != "" && !m.started {
		m.commentary = phase == "commentary"
	}
	m.known = true
	content := item.Get("content")
	if content.Type == gjson.String {
		s.text(m, 0, content.Str, true, gjson.Result{}, emit)
	} else if content.IsArray() {
		var index int64
		content.ForEach(func(_, part gjson.Result) bool {
			if text := CodexPartText(part); text != "" {
				s.text(m, index, text, true, gjson.Result{}, emit)
			}
			index++
			return true
		})
	}
	s.closeMessage(m, emit)
}

// Finish also covers upstreams that omitted output_item.done entirely.
func (s *CodexMessageStream) Finish(response gjson.Result, emit func(CodexMessageText)) {
	var index int64
	ordinal := 0
	response.Get("output").ForEach(func(_, item gjson.Result) bool {
		if item.Get("type").Str == "message" {
			id := item.Get("id").Str
			m := s.byID[id]
			if m == nil && ordinal < len(s.messages) {
				candidate := s.messages[ordinal]
				if (id == "" || candidate.id == "") && (candidate.index < 0 || candidate.index == index || candidate.done && s.byIndex[index] == nil) {
					m = candidate
				}
			}
			if m == nil {
				m = s.message(id, index, false)
			}
			s.snapshot(m, item, emit)
			ordinal++
		}
		index++
		return true
	})
	for _, m := range s.messages {
		if !m.done {
			s.closeMessage(m, emit)
		}
	}
	*s = CodexMessageStream{}
}

// Observe handles message events only. Other output items keep their native paths.
func (s *CodexMessageStream) Observe(kind string, event gjson.Result, emit func(CodexMessageText)) bool {
	var item gjson.Result
	switch kind {
	case "response.output_item.added", "response.output_item.done":
		item = event.Get("item")
		if item.Get("type").Str != "message" {
			return false
		}
	case "response.output_text.delta", "response.refusal.delta", "response.output_text.done", "response.refusal.done":
	case "response.content_part.done":
		if part := event.Get("part.type").Str; part != "output_text" && part != "refusal" {
			return false
		}
	default:
		return false
	}
	id := item.Get("id").Str
	if id == "" {
		id = event.Get("item_id").Str
	}
	index := int64(-1)
	if key := event.Get("output_index"); key.Type == gjson.Number {
		index = key.Int()
	}
	added := kind == "response.output_item.added"
	m := s.message(id, index, added)
	if m.done {
		return true
	}
	phase := item.Get("phase").Str
	if phase == "" {
		phase = event.Get("phase").Str
	}
	if phase != "" && !m.started {
		m.commentary = phase == "commentary"
		m.known = true
	}
	if added || id == "" && index < 0 && m.id == "" && m.index < 0 {
		m.known = true
	}
	if added {
		s.deliver(m, "", emit)
	} else if item.Exists() {
		s.snapshot(m, item, emit)
	} else {
		var text string
		delta := kind == "response.output_text.delta" || kind == "response.refusal.delta"
		switch kind {
		case "response.output_text.done":
			text = event.Get("text").Str
		case "response.refusal.done":
			text = event.Get("refusal").Str
		case "response.content_part.done":
			text = CodexPartText(event.Get("part"))
		default:
			text = event.Get("delta").Str
		}
		s.text(m, event.Get("content_index").Int(), text, !delta, event.Get("sequence_number"), emit)
	}
	return true
}
