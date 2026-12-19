package codexvideo

import (
	"encoding/json"
	"math"
	"strings"

	"github.com/tidwall/gjson"
)

type clientSize struct {
	Width  int `json:"width"`
	Height int `json:"height"`
}

func (s clientSize) valid() bool {
	return s.Width > 0 && s.Width <= 65536 && s.Height > 0 && s.Height <= 65536
}

type clientFrames struct {
	FPS  float64     `json:"fps"`
	Size *clientSize `json:"size,omitempty"`
	Crop *struct {
		X *int `json:"x"`
		Y *int `json:"y"`
		clientSize
	} `json:"crop,omitempty"`
}

// Project both replayed public calls and generated function arguments onto
// the same fields. Never merge arbitrary model output into the public item.
type clientArgs struct {
	VideoID     string        `json:"video_id,omitempty"`
	Start       *float64      `json:"start_seconds,omitempty"`
	End         *float64      `json:"end_seconds,omitempty"`
	Modalities  []string      `json:"modalities,omitempty"`
	Frames      *clientFrames `json:"frames,omitempty"`
	Compression *float64      `json:"compression,omitempty"`
}

type clientCall struct {
	id, kind string
	args     clientArgs
	audio    bool
}

func (b *ClientBridge) parseCall(kind, id, raw string, replay bool) (clientCall, error) {
	c := clientCall{id: id, kind: kind}
	a := &c.args
	if !clientID(id) || len(raw) > clientArgsLimit || !json.Valid([]byte(raw)) {
		return c, errClientCall
	}
	root := gjson.Parse(raw)
	if !clientObject(root) || !b.videos[root.Get("video_id").Str] {
		return c, errClientCall
	}
	for _, path := range []string{"frames", "frames.size", "frames.crop"} {
		if v := root.Get(path); v.Type != gjson.Null && !clientObject(v) {
			return c, errClientCall
		}
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	if !replay {
		dec.DisallowUnknownFields()
	}
	if dec.Decode(a) != nil || a.VideoID != root.Get("video_id").Str {
		return c, errClientCall
	}
	if kind == "video_metadata_call" {
		if a.Start != nil || a.End != nil || len(a.Modalities) != 0 || a.Frames != nil || a.Compression != nil {
			return c, errClientCall
		}
		return c, nil
	}
	if a.Start == nil || a.End == nil || *a.Start < 0 || *a.Start >= *a.End || *a.End > 1e9 ||
		len(a.Modalities) == 0 || len(a.Modalities) > 2 || a.Compression != nil && (*a.Compression < 0 || *a.Compression > 1) {
		return c, errClientCall
	}
	frames := false
	for _, modality := range a.Modalities {
		switch {
		case modality == "frames" && !frames:
			frames = true
		case modality == "audio" && !c.audio:
			c.audio = true
		default:
			return c, errClientCall
		}
	}
	if frames != (a.Frames != nil) || c.audio && *a.End-*a.Start < 0.0125-1e-9 {
		return c, errClientCall
	}
	if f := a.Frames; f != nil {
		if f.FPS <= 0 || f.FPS > 1000 || math.Ceil((*a.End-*a.Start)*f.FPS) > clientFrameLimit || f.Size != nil && !f.Size.valid() {
			return c, errClientCall
		}
		if crop := f.Crop; crop != nil && (!crop.valid() || crop.X == nil || crop.Y == nil || *crop.X < 0 || *crop.Y < 0 || *crop.X > 65536-crop.Width || *crop.Y > 65536-crop.Height) {
			return c, errClientCall
		}
	}
	return c, nil
}

func (b *ClientBridge) prepareInput(input []gjson.Result, edits *clientEdits) error {
	var pending []clientCall
	ordinary := make(map[string]bool)
	var media clientMedia
	refs := 0
	record := func(v gjson.Result, raw string) {
		edits.replace(v, raw)
		b.checks = append(b.checks, clientFingerprint(gjson.Parse(raw)))
	}
	for _, item := range input {
		kind := item.Get("type").Str
		id := item.Get("call_id").Str
		switch kind {
		case "", "message":
			content := item.Get("content")
			if !content.IsArray() {
				continue
			}
			parts, err := clientList(content, 16384)
			if err != nil {
				return err
			}
			if !clientObject(item) {
				return errClientRequest
			}
			for _, part := range parts {
				if part.Get("type").Str == "input_audio" {
					if err := media.countAudio(part); err != nil {
						return err
					}
				}
				if part.Get("type").Str != "input_video_reference" {
					continue
				}
				video := part.Get("video_id").Str
				if !clientObject(part) || item.Get("role").Str != "user" || !clientID(video) || part.Get("file_id").Exists() || part.Get("video_url").Exists() {
					return errClientRequest
				}
				refs++
				if refs > 64 {
					return errClientLimit
				}
				b.videos[strings.Clone(video)] = true
				record(part, `{"type":"input_text","text":`+clientText(clientReference(video))+`}`)
			}
			continue
		case "input_video_reference":
			return errClientRequest
		case "video_metadata_call", "video_read_call", "video_metadata_call_output", "video_read_call_output":
		default:
			if kind == "function_call_output" && item.Get("output").IsArray() {
				var err error
				item.Get("output").ForEach(func(_, part gjson.Result) bool {
					if part.Get("type").Str == "input_audio" {
						err = media.countAudio(part)
					}
					return err == nil
				})
				if err != nil {
					return err
				}
			}
			if id != "" {
				if b.calls[id] {
					return errClientReplay
				}
				ordinary[id] = true
			}
			continue
		}
		if !clientObject(item) || !clientID(id) || ordinary[id] || (item.Get("status").Exists() && item.Get("status").Str != "completed") {
			return errClientReplay
		}
		if strings.HasSuffix(kind, "_output") {
			if len(pending) == 0 || pending[0].id != id || pending[0].kind+"_output" != kind {
				return errClientReplay
			}
			call := pending[0]
			pending = pending[1:]
			if video := item.Get("video_id"); video.Exists() && video.Str != call.args.VideoID {
				return errClientReplay
			}
			output, err := media.output(call, item.Get("output"))
			if err != nil {
				return err
			}
			record(item, output)
			continue
		}
		if b.calls[id] {
			return errClientReplay
		}
		if len(b.calls) >= clientCallLimit {
			return errClientLimit
		}
		call, err := b.parseCall(kind, id, item.Raw, true)
		if err != nil {
			return err
		}
		pending = append(pending, call)
		b.calls[strings.Clone(id)] = true
		name := b.read
		if kind == "video_metadata_call" {
			name = b.metadata
		}
		args, _ := json.Marshal(call.args)
		record(item, `{"type":"function_call","name":`+clientText(name)+`,"call_id":`+clientText(id)+`,"arguments":`+clientText(string(args))+`}`)
	}
	if len(pending) != 0 {
		return errClientReplay
	}
	if refs == 0 {
		return errClientRequest
	}
	return nil
}
