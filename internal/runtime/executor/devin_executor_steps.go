package executor

import (
	"strings"
	"unicode/utf8"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/sjson"
)

// devinStreamSteps maps the upstream order (thought, signature, tools, text)
// onto Interactions step indexes. Tool steps stay open until the terminal frame.
type devinStreamSteps struct {
	writer            *devinStreamWriter
	index             int
	thought           devinThoughtStep
	thinking, content devinStreamText
	contentOpen       bool
	earlyText         bool
	summaryWritten    bool

	tools         devinStreamTools
	pending       []devinPendingAction
	deferredStops []int
	postToolText  []string
}

type devinStreamText struct {
	all          strings.Builder
	split        helps.UTF8SplitBuffer
	pendingBytes int
}

func (t *devinStreamText) feed(raw string) string {
	t.all.WriteString(raw)
	// Avoid copying an already complete frame through the split buffer.
	if t.pendingBytes == 0 && utf8.ValidString(raw) {
		return raw
	}
	complete := t.split.Feed([]byte(raw))
	t.pendingBytes += len(raw) - len(complete)
	return complete
}

type devinThoughtStep struct {
	index         int
	open          bool
	signature     strings.Builder
	signatureType string
	complete      bool
}

type devinPendingAction struct {
	text    string
	tool    *helps.DevinToolCallDelta
	diagKey int
}

func (s *devinStreamSteps) hasOutput() bool {
	return s.content.all.Len() > 0 || s.thinking.all.Len() > 0 || len(s.tools.slots) > 0
}

func (s *devinStreamSteps) accept(frame *helps.DevinFrameResult, signatureType string) bool {
	if frame.ThinkingText != "" && !s.emitThinking(frame.ThinkingText) {
		return false
	}
	if len(frame.DeltaSignature) > 0 || frame.DeltaSignatureType != "" {
		if !s.acceptSignature(frame.DeltaSignature, frame.DeltaSignatureType, signatureType) {
			return false
		}
	}

	// OpenAI text may stream ahead of a late signature but never ahead of
	// queued tools. Block-oriented formats wait until the signature is complete.
	for i := range frame.ToolCallDeltas {
		delta := &frame.ToolCallDeltas[i]
		key := s.tools.diagnostics.ObserveDelta(*delta)
		if s.thought.open && (s.earlyText || !s.thought.complete || len(s.pending) > 0) {
			s.pending = append(s.pending, devinPendingAction{tool: delta, diagKey: key})
		} else if !s.emitTool(*delta, key) {
			return false
		}
	}
	if frame.ContentText != "" {
		if chunk := s.content.feed(frame.ContentText); chunk != "" {
			if s.thought.open && ((!s.earlyText && !s.thought.complete) || len(s.pending) > 0) {
				s.pending = append(s.pending, devinPendingAction{text: chunk})
			} else {
				return s.emitText(chunk)
			}
		}
	}
	return true
}

func (s *devinStreamSteps) startThought() bool {
	if !s.stopContent() {
		return false
	}
	if s.thought.open {
		return true
	}
	s.thought = devinThoughtStep{index: s.index}
	event, _ := sjson.SetBytes([]byte(`{"event_type":"step.start","index":0,"step":{"type":"thought"}}`), "index", s.index)
	if !s.writer.emit(event) {
		return false
	}
	s.thought.open = true
	return true
}

func (s *devinStreamSteps) emitThinking(raw string) bool {
	if len(s.pending) > 0 && !s.flushPending() {
		return false
	}
	chunk := s.thinking.feed(raw)
	if chunk == "" {
		return true
	}
	if !s.startThought() {
		return false
	}
	delta := jsondoc.NewDocString(`{"event_type":"step.delta","index":0,"delta":{"type":"thought_summary","text":"","content":{"type":"text","text":""}}}`)
	_ = delta.Set("index", s.thought.index)
	_ = delta.Set("delta.text", chunk)
	_ = delta.Set("delta.content.text", chunk)
	return s.writer.emit(delta.Bytes())
}

func (s *devinStreamSteps) acceptSignature(raw []byte, deltaType, latestType string) bool {
	responses := s.writer.format == sdktranslator.FormatOpenAIResponse
	thought := &s.thought
	// Responses can send a type after the signature and even after text
	// starts. Only the most recent thought can receive these late deltas.
	lateType := responses && deltaType != "" && thought.index >= 0 && thought.signature.Len() > 0
	if len(raw) > 0 || lateType {
		if thought.index < 0 && (!s.contentOpen || responses) && !s.startThought() {
			return false
		}
		if len(raw) > 0 && (thought.open || responses) {
			thought.signature.Write(raw)
		}
		var signature, kind string
		if responses {
			signature, kind = thought.signature.String(), latestType
		} else {
			signature, kind = string(raw), deltaType
		}
		event := jsondoc.NewDocString(`{"event_type":"step.delta","index":0,"delta":{"type":"thought_signature","signature":""}}`)
		_ = event.Set("index", max(0, thought.index))
		_ = event.Set("delta.signature", signature)
		if kind != "" {
			_ = event.Set("delta.signature_type", kind)
		}
		if !s.writer.emit(event.Bytes()) {
			return false
		}
	}
	if !thought.open || s.earlyText {
		return true
	}
	if deltaType != "" {
		thought.signatureType = deltaType
	}
	if !thought.complete && thought.signature.Len() > 0 {
		thought.complete = isCompleteDevinThoughtSignature(thought.signature.String(), thought.signatureType)
	}
	if thought.complete && len(s.pending) > 0 {
		return s.flushPending()
	}
	return true
}

func (s *devinStreamSteps) stop(index int) bool {
	event, _ := sjson.SetBytes([]byte(`{"event_type":"step.stop","index":0}`), "index", index)
	return s.writer.emit(event)
}

func (s *devinStreamSteps) stopThought(deferStop bool) bool {
	if !s.thought.open {
		return true
	}
	if deferStop {
		// Responses reasoning items overlap model output until late signatures arrive.
		s.deferredStops = append(s.deferredStops, s.thought.index)
	} else if !s.stop(s.thought.index) {
		return false
	}
	s.thought.open = false
	if s.writer.format != sdktranslator.FormatOpenAIResponse {
		s.thought.signature.Reset()
	}
	s.index++
	return true
}

func (s *devinStreamSteps) stopContent() bool {
	if !s.contentOpen {
		return true
	}
	if !s.stop(s.index) {
		return false
	}
	s.contentOpen = false
	s.index++
	return true
}

func (s *devinStreamSteps) emitText(text string) bool {
	if !s.stopThought(s.writer.format == sdktranslator.FormatOpenAIResponse) {
		return false
	}
	if len(s.tools.slots) > 0 {
		s.postToolText = append(s.postToolText, text)
		return true
	}
	return s.writeText(text)
}

func (s *devinStreamSteps) writeText(text string) bool {
	if !s.contentOpen {
		event, _ := sjson.SetBytes([]byte(`{"event_type":"step.start","index":0,"step":{"type":"model_output"}}`), "index", s.index)
		if !s.writer.emit(event) {
			return false
		}
		s.contentOpen = true
	}
	delta := jsondoc.NewDocString(`{"event_type":"step.delta","index":0,"delta":{"type":"text","text":""}}`)
	_ = delta.Set("index", s.index)
	_ = delta.Set("delta.text", text)
	return s.writer.emit(delta.Bytes())
}

func (s *devinStreamSteps) flushPending() bool {
	if !s.stopThought(false) {
		return false
	}
	for _, action := range s.pending {
		if action.tool != nil {
			if !s.emitTool(*action.tool, action.diagKey) {
				return false
			}
		} else if !s.emitText(action.text) {
			return false
		}
	}
	s.pending = nil
	return true
}

func (s *devinStreamSteps) closeOpenSteps(cleanEOS bool) bool {
	for _, index := range s.deferredStops {
		if !s.stop(index) {
			return false
		}
	}
	s.deferredStops = nil
	if !s.flushPending() {
		return false
	}

	// Slots are appended in step order. Finish them before emitting the
	// buffered assistant text so tool widgets precede the final answer.
	for _, slot := range s.tools.slots {
		if slot.invalidJSON && slot.invalidArgs.Len() > 0 {
			if !s.finishToolArguments(slot, cleanEOS) {
				return false
			}
		}
		if !s.stop(slot.stepIndex) {
			return false
		}
	}
	s.tools = devinStreamTools{}
	for _, text := range s.postToolText {
		if !s.writeText(text) {
			return false
		}
	}
	s.postToolText = nil
	return s.stopContent()
}

type devinStreamTools struct {
	slots       []*devinToolSlot
	byID        map[string]*devinToolSlot
	last        *devinToolSlot
	diagnostics *helps.DevinApplyPatchDiagnostics
}

type devinToolSlot struct {
	stepIndex, diagKey   int
	id, name             string
	hasJSON, invalidJSON bool
	invalidArgs          strings.Builder
}

func (s *devinStreamSteps) emitTool(delta helps.DevinToolCallDelta, diagKey int) bool {
	delta.ID = helps.EncodeDevinToolCallID(delta.ID)
	if !s.stopThought(false) || !s.stopContent() {
		return false
	}

	tools := &s.tools
	slot := tools.last
	if delta.ID != "" {
		slot = tools.byID[delta.ID]
	}
	start := slot == nil
	if start {
		if len(tools.slots) >= maxDevinToolCalls {
			log.Warnf("devin executor: total tool calls exceeded max %d, dropping", maxDevinToolCalls)
			return true
		}
		slot = &devinToolSlot{stepIndex: s.index, diagKey: diagKey, id: delta.ID, name: delta.Name}
		s.index++
		tools.slots = append(tools.slots, slot)
		if delta.ID != "" {
			if tools.byID == nil {
				tools.byID = make(map[string]*devinToolSlot)
			}
			tools.byID[delta.ID] = slot
		}
	} else if slot.name == "" && delta.Name != "" {
		// Only a late first name can amend an already emitted tool start.
		slot.name = delta.Name
		start = true
	}
	tools.last = slot
	if start {
		doc := jsondoc.NewDocString(`{"event_type":"step.start","index":0,"step":{"type":"function_call","name":"","id":"","call_id":"","arguments":{}}}`)
		_ = doc.Set("index", slot.stepIndex)
		_ = doc.Set("step.name", slot.name)
		_ = doc.Set("step.id", slot.id)
		_ = doc.Set("step.call_id", slot.id)
		if !s.writer.emit(doc.Bytes()) {
			return false
		}
	}
	if diagKey >= 0 {
		slot.diagKey = diagKey
	}
	return s.acceptToolArguments(slot, delta)
}

func (slot *devinToolSlot) takeInvalidArgs() string {
	raw := slot.invalidArgs.String()
	slot.invalidArgs.Reset()
	return raw
}

func (s *devinStreamSteps) acceptToolArguments(slot *devinToolSlot, delta helps.DevinToolCallDelta) bool {
	slot.hasJSON = slot.hasJSON || delta.Arguments != ""
	slot.invalidJSON = slot.invalidJSON || delta.InvalidJSONStr != ""
	patchRequested := s.tools.diagnostics != nil

	// A name may arrive after the first invalid_json_str prefix. Ordinary
	// tools can release that prefix immediately once their name is known.
	if slot.invalidJSON && slot.invalidArgs.Len() > 0 && slot.name != "" {
		if !patchRequested || !helps.IsDevinPatchTool(s.writer.original, slot.name) {
			slot.invalidJSON = false
			if !s.writer.arguments(slot.stepIndex, slot.takeInvalidArgs(), true) {
				return false
			}
		} else if slot.hasJSON || !helps.CanBeDevinBareApplyPatchPrefix(slot.invalidArgs.String()) {
			return s.writer.arguments(slot.stepIndex, slot.takeInvalidArgs(), true)
		}
	}
	if delta.InvalidJSONStr != "" && patchRequested && (slot.name == "" || helps.IsDevinPatchTool(s.writer.original, slot.name)) {
		slot.invalidArgs.WriteString(delta.InvalidJSONStr)
		if slot.name != "" && (slot.hasJSON || !helps.CanBeDevinBareApplyPatchPrefix(slot.invalidArgs.String())) {
			return s.writer.arguments(slot.stepIndex, slot.takeInvalidArgs(), true)
		}
		return true
	}
	if delta.Arguments != "" && slot.invalidJSON && patchRequested && (slot.name == "" || helps.IsDevinPatchTool(s.writer.original, slot.name)) {
		slot.invalidArgs.WriteString(delta.Arguments)
		if slot.name != "" {
			return s.writer.arguments(slot.stepIndex, slot.takeInvalidArgs(), true)
		}
		return true
	}
	if delta.Arguments != "" {
		return s.writer.arguments(slot.stepIndex, delta.Arguments, false)
	}
	if delta.InvalidJSONStr != "" {
		return s.writer.arguments(slot.stepIndex, delta.InvalidJSONStr, true)
	}
	return true
}

func (s *devinStreamSteps) finishToolArguments(slot *devinToolSlot, cleanEOS bool) bool {
	raw := slot.takeInvalidArgs()
	if cleanEOS && s.writer.ctx.Err() == nil && !slot.hasJSON && slot.name != "" && helps.IsDevinPatchTool(s.writer.original, slot.name) {
		if wrapped, ok := helps.RecoverDevinBareApplyPatch(raw); ok {
			s.tools.diagnostics.MarkRecovered(slot.diagKey)
			return s.writer.arguments(slot.stepIndex, wrapped, false)
		}
	}
	return s.writer.arguments(slot.stepIndex, raw, true)
}

func (w *devinStreamWriter) arguments(index int, value string, invalid bool) bool {
	delta := jsondoc.NewDocString(`{"event_type":"step.delta","index":0,"delta":{"type":"arguments_delta","arguments":""}}`)
	_ = delta.Set("index", index)
	_ = setDevinStringWithoutHTMLEscapeDoc(delta, "delta.arguments", value)
	if invalid {
		_ = delta.Set("delta.invalid_json_str", true)
	}
	return w.emit(delta.Bytes())
}
