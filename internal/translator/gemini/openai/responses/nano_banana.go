package responses

import (
	"crypto/sha256"
	"fmt"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type nanoImageStream struct {
	expected int
	finished map[int64]bool
	items    map[int][]byte
	seen     map[nanoPartKey]bool
}

type nanoPartKey struct {
	candidate int64
	position  int
	digest    [32]byte
}

func newNanoImageStream(request, original []byte) *nanoImageStream {
	count := gjson.GetBytes(request, "generationConfig.candidateCount").Int()
	if count < 1 {
		count = gjson.GetBytes(request, "request.generationConfig.candidateCount").Int()
	}
	if count < 1 {
		count = gjson.GetBytes(original, `tools.#(type=="image_generation").n`).Int()
	}
	return &nanoImageStream{expected: max(1, int(count)), finished: make(map[int64]bool), items: make(map[int][]byte), seen: make(map[nanoPartKey]bool)}
}

func nanoOutputItem(part gjson.Result, id string, idx int) []byte {
	if part.Get("thought").Bool() {
		return nil
	}
	image := part.Get("inlineData")
	if !image.Exists() {
		image = part.Get("inline_data")
	}
	mime := image.Get("mimeType").String()
	if mime == "" {
		mime = image.Get("mime_type").String()
	}
	mime, _, _ = strings.Cut(strings.ToLower(mime), ";")
	data := image.Get("data").String()
	if !strings.HasPrefix(mime, "image/") || data == "" {
		return nil
	}
	format := strings.TrimPrefix(mime, "image/")
	if format == "svg+xml" {
		format = "svg"
	}
	item := []byte(`{"type":"image_generation_call","status":"completed"}`)
	item, _ = sjson.SetBytes(item, "id", fmt.Sprintf("ig_%s_%d", strings.TrimPrefix(id, "resp_"), idx))
	item, _ = sjson.SetBytes(item, "output_format", format)
	item, _ = sjson.SetBytes(item, "result", data)
	return item
}

func (s *nanoImageStream) collect(root gjson.Result, st *geminiToResponsesState, next func() int) [][]byte {
	var events [][]byte
	for i, candidate := range root.Get("candidates").Array() {
		index := int64(i)
		if v := candidate.Get("index"); v.Exists() {
			index = v.Int()
		}
		if candidate.Get("finishReason").String() != "" {
			s.finished[index] = true
		}
		for j, part := range candidate.Get("content.parts").Array() {
			idx := st.NextIndex
			item := nanoOutputItem(part, st.ResponseID, idx)
			if item == nil {
				continue
			}
			key := nanoPartKey{index, j, sha256.Sum256([]byte(gjson.GetBytes(item, "result").String()))}
			if s.seen[key] {
				continue
			}
			s.seen[key] = true
			st.NextIndex++
			s.items[idx] = item
			added := []byte(`{"type":"image_generation_call","status":"in_progress"}`)
			added, _ = sjson.SetBytes(added, "id", gjson.GetBytes(item, "id").String())
			for _, event := range []string{"response.output_item.added", "response.output_item.done"} {
				msg, _ := sjson.SetBytes(nil, "type", event)
				msg, _ = sjson.SetBytes(msg, "sequence_number", next())
				msg, _ = sjson.SetBytes(msg, "output_index", idx)
				if event == "response.output_item.added" {
					msg, _ = sjson.SetRawBytes(msg, "item", added)
				} else {
					msg, _ = sjson.SetRawBytes(msg, "item", item)
				}
				events = append(events, emitEvent(event, msg))
			}
		}
	}
	return events
}

// AwaitingImageCandidates prevents transport-level terminal markers from
// truncating a multi-image response after the first candidate's usage event.
func (st *geminiToResponsesState) AwaitingImageCandidates() bool {
	return st.images != nil && st.images.expected > 1 && len(st.images.finished) < st.images.expected
}
