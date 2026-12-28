package live

import (
	"bytes"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// Bound both file bytes and multipart overhead even on chunked uploads.
// A project is selected only after the complete request has been validated.
const (
	maxAudioFile       = 25 << 20
	MaxAudioEnvelope   = maxAudioFile + 2<<20
	maxAudioParameters = 2 << 20
)

var audioField = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}(\[[a-z0-9_]{0,64}\]){0,2}$`)

func (h *Handler) HandleAudioTranscriptions(c *gin.Context) { h.projectFile(c, false) }
func (h *Handler) HandleAudioTranslations(c *gin.Context)   { h.projectFile(c, true) }

func (h *Handler) projectFile(c *gin.Context, translation bool) {
	p := h.projectRequest(c, projectFileAudio)
	if p == nil {
		return
	}
	defer p.finish()
	kind, params, err := mime.ParseMediaType(c.GetHeader("Content-Type"))
	enc := strings.Join(c.Request.Header.Values("Content-Encoding"), ",")
	if err != nil || kind != "multipart/form-data" || params["boundary"] == "" || (enc != "" && !strings.EqualFold(enc, "identity")) {
		p.fail(c, 415, "invalid_audio_upload", "Expected uncompressed multipart/form-data")
		return
	}
	if c.Request.ContentLength > MaxAudioEnvelope {
		p.fail(c, 413, "audio_too_large", "Audio upload exceeds the size limit")
		return
	}
	if c.Request.URL.RawQuery != "" {
		p.fail(c, 400, "invalid_audio_upload", "Use multipart fields for audio options")
		return
	}
	// Spool once: the model field can legally follow a large file. Use a
	// private, random file and remove the directory entry early where supported.
	spool, err := os.CreateTemp("", "cpa-audio-*")
	if err != nil {
		p.fail(c, 503, "audio_unavailable", "Audio upload storage unavailable")
		return
	}
	unlinked := os.Remove(spool.Name()) == nil
	defer func() {
		_ = spool.Close()
		if !unlinked {
			_ = os.Remove(spool.Name())
		}
	}()
	model, ct, status := stageProjectAudio(c.Request.Body, params["boundary"], spool)
	if status != 0 {
		p.fail(c, status, "invalid_audio_upload", "Expected a single model and a supported audio file up to 25 MB")
		return
	}
	cap := registry.ProjectMediaModel(model)
	if translation && !cap.Translation || !translation && !cap.Transcription {
		p.fail(c, 400, "invalid_audio_model", "Unsupported model for this audio endpoint")
		return
	}
	size, err := spool.Seek(0, io.SeekCurrent)
	if err != nil {
		p.fail(c, 503, "audio_unavailable", "Audio upload storage unavailable")
		return
	}
	path := "/audio/transcriptions"
	if translation {
		path = "/audio/translations"
	}
	p.runFileAudio(c, model, projectHTTP{method: http.MethodPost, path: path, contentType: ct, accept: "*/*", body: io.NewSectionReader(spool, 0, size), length: size, timeout: 30 * time.Minute}, 0)
}

func stageProjectAudio(src io.Reader, boundary string, output io.Writer) (string, string, int) {
	limited := &io.LimitedReader{R: src, N: MaxAudioEnvelope + 1}
	in := multipart.NewReader(limited, boundary)
	out := multipart.NewWriter(output)
	var model string
	var file bool
	budget := int64(maxAudioParameters)
	for count := 0; ; count++ {
		part, err := in.NextRawPart()
		if errors.Is(err, io.EOF) {
			break
		}
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) || limited.N == 0 {
			return "", "", 413
		}
		if err != nil || count >= 128 || part.Header.Get("Content-Transfer-Encoding") != "" || len(part.Header.Values("Content-Disposition")) != 1 {
			return "", "", 400
		}
		name := part.FormName()
		if !audioField.MatchString(name) || strings.HasPrefix(name, "model[") || strings.HasPrefix(name, "file[") {
			return "", "", 400
		}
		if name == "file" {
			if file {
				return "", "", 400
			}
			file = true
			ext := strings.ToLower(filepath.Ext(part.FileName()))
			switch ext {
			case ".flac", ".mp3", ".mp4", ".mpeg", ".mpga", ".m4a", ".ogg", ".wav", ".webm":
			default:
				return "", "", 400
			}
			dst, err := out.CreateFormFile("file", "audio"+ext)
			if err != nil {
				return "", "", 503
			}
			n, err := io.Copy(dst, io.LimitReader(part, maxAudioFile+1))
			if n > maxAudioFile || errors.As(err, &tooLarge) {
				return "", "", 413
			}
			if err != nil || n == 0 {
				return "", "", 400
			}
			continue
		}
		if part.FileName() != "" {
			return "", "", 400
		}
		value, err := io.ReadAll(io.LimitReader(part, budget+1))
		budget -= int64(len(value))
		if budget < 0 || errors.As(err, &tooLarge) {
			return "", "", 413
		}
		if err != nil || !utf8.Valid(value) {
			return "", "", 400
		}
		if name == "model" {
			if model != "" || len(value) == 0 || len(value) > 128 {
				return "", "", 400
			}
			model = string(value)
		}
		field, err := out.CreateFormField(name)
		if err != nil {
			return "", "", 503
		}
		_, err = field.Write(value)
		clear(value)
		if err != nil {
			return "", "", 503
		}
	}
	if limited.N == 0 {
		return "", "", 413
	}
	if !file || model == "" {
		return "", "", 400
	}
	if out.Close() != nil {
		return "", "", 503
	}
	return model, out.FormDataContentType(), 0
}

func (h *Handler) HandleAudioSpeech(c *gin.Context) {
	p := h.projectRequest(c, projectFileAudio)
	if p == nil {
		return
	}
	defer p.finish()
	data := p.readJSON(c)
	if data == nil {
		return
	}
	fields := liveFields(data, "model", "input", "voice", "response_format", "speed", "instructions", "stream_format")
	name := liveString(fields["model"])
	text := liveString(fields["input"])
	if !registry.ProjectMediaModel(name).Speech || text == "" || len(fields["voice"]) == 0 || c.Request.URL.RawQuery != "" {
		p.fail(c, 400, "invalid_audio_request", "Expected a supported speech model, input and voice")
		return
	}
	p.runFileAudio(c, name, projectHTTP{method: http.MethodPost, path: "/audio/speech", contentType: "application/json", accept: "*/*", body: bytes.NewReader(data), timeout: 5 * time.Minute}, int64(utf8.RuneCountInString(text)))
}

func (p *projectRequest) runFileAudio(c *gin.Context, model string, req projectHTTP, characters int64) {
	lease := p.acquire(c, auth.ProjectMediaRequest{Model: model})
	if lease == nil {
		return
	}
	defer lease.Close()
	if lease.Model() != model || p.admission.commit() != nil {
		p.fail(c, 503, "project_unavailable", "Audio model unavailable")
		return
	}
	selected := lease.CloneAuth()
	meter := p.handler.newSessionUsage(p.ctx, selected, model, usage.TransportHTTP, true)
	target, _ := projectURL(selected.Attributes["base_url"], req.path)
	meter.target(target)
	result := audioEvidence{model: model, characters: characters}
	resp, done := p.send(c, lease, req)
	if resp != nil {
		defer done()
		result.deliver(c, resp)
	} else {
		result.failed = true
	}
	result.publish(meter, c.Writer.Status())
}
