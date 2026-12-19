package api

import (
	"bytes"
	"context"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

const (
	videoRouteModel = "video-route-model"
	videoOwner      = "video-owner"
	videoOther      = "video-other"
	videoBlocked    = "video-blocked"
	videoOAuthID    = "video-route-oauth"
	videoKeyID      = "video-route-api-key"
)

type videoRouteCall struct {
	authID, model, body, alt string
	media                    []byte
	stream                   bool
}

type videoRouteExecutor struct {
	auth.ProviderExecutor
	calls []videoRouteCall
	run   func(context.Context, core.Request) error
}

func (*videoRouteExecutor) Identifier() string { return "codex" }

func (e *videoRouteExecutor) record(ctx context.Context, a *auth.Auth, req core.Request, alt string, stream bool) {
	e.calls = append(e.calls, videoRouteCall{
		authID: a.ID, model: req.Model, body: string(req.Payload), alt: alt,
		media: bytes.Clone(codexvideo.File(ctx)), stream: stream,
	})
}

func (e *videoRouteExecutor) Execute(ctx context.Context, a *auth.Auth, req core.Request, opts core.Options) (core.Response, error) {
	e.record(ctx, a, req, opts.Alt, opts.Stream)
	if e.run != nil {
		if err := e.run(ctx, req); err != nil {
			return core.Response{}, err
		}
	}
	return core.Response{
		Payload: []byte(`{"id":"resp_video","object":"response","status":"completed","output":[]}`),
		Headers: http.Header{"Content-Type": {"text/event-stream"}, "X-Upstream": {"ok"}, "Set-Cookie": {"private=1"}},
	}, nil
}

func (e *videoRouteExecutor) ExecuteStream(ctx context.Context, a *auth.Auth, req core.Request, opts core.Options) (*core.StreamResult, error) {
	e.record(ctx, a, req, opts.Alt, true)
	chunks := make(chan core.StreamChunk, 1)
	chunks <- core.StreamChunk{Payload: []byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_video\",\"status\":\"completed\",\"output\":[]}}\n\n")}
	close(chunks)
	return &core.StreamResult{Chunks: chunks}, nil
}

func registerVideoRouteAuth(t *testing.T, s *Server, a *auth.Auth) {
	t.Helper()
	a.Provider, a.Status = "codex", auth.StatusActive
	if _, err := s.handlers.AuthManager.Register(auth.WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(a.ID, "codex", []*registry.ModelInfo{{ID: videoRouteModel}})
	t.Cleanup(func() { reg.UnregisterClient(a.ID) })
}

func newVideoRouteServer(t *testing.T, enabled bool) (*Server, *videoRouteExecutor) {
	t.Helper()
	source := "{}\n"
	if enabled {
		source = "multimedia:\n  codex-video: true\n"
	}
	parsed, err := config.ParseConfigBytes([]byte(source))
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Multimedia.CodexVideo != enabled {
		t.Fatalf("parsed multimedia.codex-video = %t, want %t", parsed.Multimedia.CodexVideo, enabled)
	}
	s := newTestServerWithConfig(t, func(cfg *config.Config) {
		cfg.Debug = false
		cfg.Multimedia = parsed.Multimedia
		cfg.APIKeys = []string{videoOwner, videoOther, videoBlocked}
		cfg.APIKeyGroups = []config.APIKeyGroup{
			{APIKey: videoOwner, Providers: []string{"codex"}},
			{APIKey: videoOther, Providers: []string{"codex"}},
			{APIKey: videoBlocked, Providers: []string{"claude"}},
		}
		cfg.PassthroughHeaders = true
		cfg.NonStreamKeepAliveInterval = 1
		cfg.RequestRetry = 2
	})
	t.Cleanup(s.codexLive.Close)
	exec := new(videoRouteExecutor)
	s.handlers.AuthManager.RegisterExecutor(exec)
	// Both higher-priority credentials must be skipped for a local MP4.
	registerVideoRouteAuth(t, s, &auth.Auth{
		ID:         "video-route-custom",
		Attributes: map[string]string{"base_url": "https://example.invalid", "priority": "200"},
		Metadata:   map[string]any{"access_token": "fixture", "account_id": "custom"},
	})
	registerVideoRouteAuth(t, s, &auth.Auth{ID: videoKeyID, Attributes: map[string]string{"api_key": "fixture", "priority": "100"}})
	registerVideoRouteAuth(t, s, &auth.Auth{ID: videoOAuthID, Metadata: map[string]any{"access_token": "fixture", "account_id": "official"}})
	return s, exec
}

func newVideoRouteRequest(ctx context.Context, method, path, key, contentType string, body io.Reader) *http.Request {
	req := httptest.NewRequestWithContext(ctx, method, path, body)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	req.Header.Set("Content-Type", contentType)
	return req
}

func videoRouteRequest(t *testing.T, s *Server, method, path, key, contentType string, body io.Reader, want int) *httptest.ResponseRecorder {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := newVideoRouteRequest(ctx, method, path, key, contentType, body)
	w := httptest.NewRecorder()
	s.engine.ServeHTTP(w, req)
	if w.Code != want {
		t.Fatalf("%s %s: got %d, want %d: %s", method, path, w.Code, want, w.Body.String())
	}
	return w
}

func videoRouteMP4() []byte {
	// Minimal ISO BMFF file with one video track.
	box := func(name, body string) string {
		return string([]byte{0, 0, 0, byte(len(body) + 8)}) + name + body
	}
	handler := box("hdlr", strings.Repeat("\x00", 8)+"vide")
	return []byte(box("ftyp", "isom\x00\x00\x02\x00isommp42") + box("moov", box("trak", box("mdia", handler))) + box("mdat", "X"))
}

func videoRouteUploadForm(t *testing.T) (*bytes.Buffer, string) {
	t.Helper()
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	if err := form.WriteField("purpose", "user_data"); err != nil {
		t.Fatal(err)
	}
	file, err := form.CreateFormFile("file", "test.mp4")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(videoRouteMP4()); err != nil {
		t.Fatal(err)
	}
	if err := form.Close(); err != nil {
		t.Fatal(err)
	}
	return &body, form.FormDataContentType()
}

func uploadVideoRouteFile(t *testing.T, s *Server, key string, want int) string {
	t.Helper()
	body, contentType := videoRouteUploadForm(t)
	w := videoRouteRequest(t, s, http.MethodPost, "/v1/files", key, contentType, body, want)
	info := gjson.ParseBytes(w.Body.Bytes())
	id := info.Get("id").String()
	if want == http.StatusOK {
		if !strings.HasPrefix(id, "file-cpav-") || info.Get("bytes").Int() != int64(len(videoRouteMP4())) ||
			info.Get("purpose").String() != "user_data" || info.Get("object").String() != "file" {
			t.Fatalf("unexpected uploaded file: %s", w.Body.String())
		}
	} else if id != "" {
		t.Fatal("rejected upload returned a file ID")
	}
	return id
}

func deleteVideoRouteFile(t *testing.T, s *Server, key, id string, want int) {
	t.Helper()
	w := videoRouteRequest(t, s, http.MethodDelete, "/v1/files/"+id, key, "", nil, want)
	if want == http.StatusOK && (!gjson.GetBytes(w.Body.Bytes(), "deleted").Bool() || gjson.GetBytes(w.Body.Bytes(), "id").String() != id) {
		t.Fatalf("unexpected deletion response: %s", w.Body.String())
	}
}

func videoRoutePrompt(id string) string {
	return `{"model":"` + videoRouteModel + `","tools":[{"type":"video_read","execution":"server"}],"input":[{"role":"user","content":[{"type":"input_video_reference","execution":"server","file_id":"` + id + `"},{"type":"input_text","text":"What changes?"}]}]}`
}

func videoRouteResponse(t *testing.T, s *Server, key, prompt string, status int, code string) *httptest.ResponseRecorder {
	t.Helper()
	w := videoRouteRequest(t, s, http.MethodPost, "/v1/responses", key, "application/json", strings.NewReader(prompt), status)
	if got := gjson.GetBytes(w.Body.Bytes(), "error.code").String(); got != code {
		t.Fatalf("response error code = %q, want %q: %s", got, code, w.Body.String())
	}
	return w
}

func TestVideoFileToResponses(t *testing.T) {
	s, exec := newVideoRouteServer(t, true)
	uploadVideoRouteFile(t, s, "", http.StatusUnauthorized)
	uploadVideoRouteFile(t, s, "unknown-key", http.StatusUnauthorized)
	uploadVideoRouteFile(t, s, videoBlocked, http.StatusNotFound)
	id := uploadVideoRouteFile(t, s, videoOwner, http.StatusOK)
	prompt := videoRoutePrompt(id)
	deleteVideoRouteFile(t, s, "", id, http.StatusUnauthorized)
	deleteVideoRouteFile(t, s, videoOther, id, http.StatusNotFound)
	videoRouteResponse(t, s, "", prompt, http.StatusUnauthorized, "")
	videoRouteResponse(t, s, videoOther, prompt, http.StatusNotFound, "video_file_not_found")
	if len(exec.calls) != 0 {
		t.Fatal("unauthorized request reached the executor")
	}

	check := func(t *testing.T, model string) *httptest.ResponseRecorder {
		t.Helper()
		before := len(exec.calls)
		body := strings.Replace(prompt, videoRouteModel, model, 1)
		w := videoRouteResponse(t, s, videoOwner, body, http.StatusOK, "")
		if len(exec.calls) != before+1 {
			t.Fatalf("got %d executions for one response", len(exec.calls)-before)
		}
		call := exec.calls[before]
		if call.authID != videoOAuthID || call.model != model || call.alt != "" || call.stream {
			t.Fatalf("unexpected video route: auth=%q model=%q alt=%q stream=%t", call.authID, call.model, call.alt, call.stream)
		}
		if !bytes.Equal(call.media, videoRouteMP4()) || gjson.Get(call.body, "input.0.content.0.file_id").String() != id ||
			gjson.Get(call.body, "input.0.content.1.text").String() != "What changes?" || gjson.Get(call.body, "tools.0.type").String() != "video_read" {
			t.Fatal("executor did not receive the uploaded MP4, reference, text and tool together")
		}
		if !gjson.ValidBytes(w.Body.Bytes()) || gjson.GetBytes(w.Body.Bytes(), "id").String() != "resp_video" || w.Result().Header.Get("Content-Type") != "application/json" {
			t.Fatalf("unexpected response: %s", w.Body.String())
		}
		return w
	}
	w := check(t, videoRouteModel)
	if w.Result().Header.Get("X-Upstream") != "ok" || w.Result().Header.Get("Set-Cookie") != "" {
		t.Fatal("unexpected response header filtering")
	}
	synctest.Test(t, func(t *testing.T) {
		exec.run = func(context.Context, core.Request) error {
			time.Sleep(2200 * time.Millisecond)
			return nil
		}
		w := check(t, videoRouteModel+"(high)")
		if !w.Flushed || !strings.HasPrefix(w.Body.String(), "\n\n") {
			t.Fatal("missing non-streaming JSON keepalive")
		}
	})
	exec.run = nil
	deleteVideoRouteFile(t, s, videoOwner, id, http.StatusOK)
	deleteVideoRouteFile(t, s, videoOwner, id, http.StatusNotFound)
	videoRouteResponse(t, s, videoOwner, prompt, http.StatusNotFound, "video_file_not_found")
	if len(exec.calls) != 2 {
		t.Fatal("deleted file reached the executor")
	}
}

func TestServerCodexVideoDefaultAndReload(t *testing.T) {
	s, exec := newVideoRouteServer(t, false)
	reload := func(enabled bool, provider string) {
		t.Helper()
		next, err := config.Clone(s.currentConfig())
		if err != nil {
			t.Fatal(err)
		}
		next.Multimedia.CodexVideo = enabled
		next.APIKeyGroups[0].Providers = []string{provider}
		if err := s.UpdateClients(next); err != nil {
			t.Fatal(err)
		}
	}
	uploadVideoRouteFile(t, s, "", http.StatusUnauthorized)
	uploadVideoRouteFile(t, s, videoOwner, http.StatusNotFound)
	missing := "file-cpav-" + strings.Repeat("0", 32)
	deleteVideoRouteFile(t, s, videoOwner, missing, http.StatusNotFound)
	videoRouteResponse(t, s, videoOwner, videoRoutePrompt(missing), http.StatusBadRequest, "codex_video_disabled")

	reload(true, "codex")
	id := uploadVideoRouteFile(t, s, videoOwner, http.StatusOK)
	prompt := videoRoutePrompt(id)
	videoRouteResponse(t, s, videoOwner, prompt, http.StatusOK, "")
	reload(true, "claude")
	uploadVideoRouteFile(t, s, videoOwner, http.StatusNotFound)
	videoRouteResponse(t, s, videoOwner, prompt, http.StatusForbidden, "provider_not_allowed")

	reload(false, "codex")
	uploadVideoRouteFile(t, s, videoOwner, http.StatusNotFound)
	videoRouteResponse(t, s, videoOwner, prompt, http.StatusBadRequest, "codex_video_disabled")
	// Disabling uploads must not prevent an owner from releasing stored data.
	deleteVideoRouteFile(t, s, videoOther, id, http.StatusNotFound)
	deleteVideoRouteFile(t, s, videoOwner, id, http.StatusOK)
	reload(true, "codex")
	videoRouteResponse(t, s, videoOwner, prompt, http.StatusNotFound, "video_file_not_found")
	if len(exec.calls) != 1 || exec.calls[0].authID != videoOAuthID || !bytes.Equal(exec.calls[0].media, videoRouteMP4()) {
		t.Fatal("hot reload allowed an unexpected execution or lost the uploaded file")
	}
}

func TestServerCodexVideoRejectsUnsupportedRoutes(t *testing.T) {
	s, exec := newVideoRouteServer(t, true)
	id := uploadVideoRouteFile(t, s, videoOwner, http.StatusOK)
	prompt := videoRoutePrompt(id)
	for _, tc := range []struct{ name, body string }{
		{"stream", `{"stream":true,` + prompt[1:]},
		{"continuation", `{"previous_response_id":"resp_old",` + prompt[1:]},
		{"replay", strings.Replace(prompt, `"input":[`, `"input":[{"type":"video_read_call","execution":"server","call_id":"old"},`, 1)},
		{"mixed-execution", strings.Replace(prompt, `"execution":"server"`, `"execution":"client"`, 1)},
		{"multiple-files", strings.Replace(prompt, `"content":[`, `"content":[{"type":"input_video_reference","execution":"server","file_id":"`+id+`"},`, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			videoRouteResponse(t, s, videoOwner, tc.body, http.StatusBadRequest, "invalid_video_request")
		})
	}
	for _, path := range []string{"/v1/responses/compact", "/backend-api/codex/responses/compact"} {
		videoRouteRequest(t, s, http.MethodPost, path, videoOwner, "application/json", strings.NewReader(prompt), http.StatusUnprocessableEntity)
	}
	unknown := strings.Replace(prompt, videoRouteModel, "unregistered-video-model", 1)
	videoRouteResponse(t, s, videoOwner, unknown, http.StatusUnprocessableEntity, "unsupported_video_model")
	if err := s.handlers.AuthManager.Delete(auth.WithSkipPersist(t.Context()), videoOAuthID); err != nil {
		t.Fatal(err)
	}
	videoRouteRequest(t, s, http.MethodPost, "/v1/responses", videoOwner, "application/json", strings.NewReader(prompt), http.StatusUnprocessableEntity)
	if len(exec.calls) != 0 {
		t.Fatalf("unsupported local video reached %q", exec.calls[0].authID)
	}
	deleteVideoRouteFile(t, s, videoOwner, id, http.StatusOK)
}

func TestServerCodexVideoNativeReplay(t *testing.T) {
	// The local upload switch does not own upstream file IDs or server history.
	s, exec := newVideoRouteServer(t, false)
	native := videoRoutePrompt("file-upstream")
	stream := `{"stream":true,` + native[1:]
	replay := `{"model":"` + videoRouteModel + `","input":[{"type":"video_read_call","execution":"server","call_id":"old","status":"completed"},{"role":"user","content":"Explain again"}]}`
	check := func(body, authID, field, want string) {
		t.Helper()
		before := len(exec.calls)
		w := videoRouteResponse(t, s, videoOwner, body, http.StatusOK, "")
		if len(exec.calls) != before+1 {
			t.Fatalf("got %d executions for one video request", len(exec.calls)-before)
		}
		call := exec.calls[before]
		if call.authID != authID || call.media != nil || call.stream != gjson.Get(body, "stream").Bool() {
			t.Fatalf("unexpected video route: auth=%q stream=%t local bytes=%d", call.authID, call.stream, len(call.media))
		}
		if !strings.Contains(w.Body.String(), "resp_video") || gjson.Get(call.body, field).String() != want {
			t.Fatalf("lost video response or request field %q", field)
		}
	}
	check(stream, videoKeyID, "input.0.content.0.file_id", "file-upstream")
	check(replay, videoKeyID, "input.0.call_id", "old")
	videoRouteRequest(t, s, http.MethodPost, "/v1/responses/compact", videoOwner, "application/json", strings.NewReader(native), http.StatusUnprocessableEntity)
	if err := s.handlers.AuthManager.Delete(auth.WithSkipPersist(t.Context()), videoKeyID); err != nil {
		t.Fatal(err)
	}
	videoRouteRequest(t, s, http.MethodPost, "/v1/responses", videoOwner, "application/json", strings.NewReader(replay), http.StatusUnprocessableEntity)
	if len(exec.calls) != 2 {
		t.Fatal("native compaction or replay without an API key reached the executor")
	}

	// A client-managed replay can use official OAuth without any staged file.
	client := `{"model":"` + videoRouteModel + `","stream":true,"tools":[{"type":"video_read","execution":"client"}],"input":[
		{"role":"user","content":[{"type":"input_video_reference","execution":"client","video_id":"clip"},{"type":"input_text","text":"When?"}]},
		{"type":"video_metadata_call","execution":"client","video_id":"clip","call_id":"meta","status":"completed"},
		{"type":"video_metadata_call_output","execution":"client","call_id":"meta","output":{"width":640,"height":480,"duration_seconds":12,"source_fps":30,"has_audio":false}}
	]}`
	check(client, videoOAuthID, "input.2.call_id", "meta")
}

type cancelVideoUploadWriter struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
}

func (w cancelVideoUploadWriter) Write(body []byte) (int, error) {
	w.cancel()
	return w.ResponseRecorder.Write(body)
}

func TestServerCodexVideoCanceledFileUpload(t *testing.T) {
	s, exec := newVideoRouteServer(t, true)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		reader, writer := io.Pipe()
		defer func() {
			if err := writer.Close(); err != nil {
				t.Error(err)
			}
		}()
		body, contentType := videoRouteUploadForm(t)
		req := newVideoRouteRequest(ctx, http.MethodPost, "/v1/files", videoOwner, contentType, reader)
		req.ContentLength = int64(body.Len())
		w := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.engine.ServeHTTP(w, req)
		}()
		// Leave the final multipart boundary incomplete. Only cancellation
		// should unblock the pending read, without waiting for the sender.
		if _, err := writer.Write(body.Bytes()[:body.Len()-8]); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("canceled multipart upload is still reading the request body")
		}
		if w.Code != http.StatusRequestTimeout || gjson.GetBytes(w.Body.Bytes(), "error.code").String() != "upload_canceled" || gjson.GetBytes(w.Body.Bytes(), "id").Exists() {
			t.Fatalf("canceled upload: %d %s", w.Code, w.Body.String())
		}
	})

	// Simulate a disconnect while returning an already committed file ID.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	body, contentType := videoRouteUploadForm(t)
	req := newVideoRouteRequest(ctx, http.MethodPost, "/v1/files", videoOwner, contentType, body)
	w := cancelVideoUploadWriter{httptest.NewRecorder(), cancel}
	s.engine.ServeHTTP(w, req)
	id := gjson.GetBytes(w.Body.Bytes(), "id").String()
	if ctx.Err() != context.Canceled || !strings.HasPrefix(id, "file-cpav-") {
		t.Fatal("fixture did not cancel during file ID delivery")
	}
	videoRouteResponse(t, s, videoOwner, videoRoutePrompt(id), http.StatusNotFound, "video_file_not_found")
	deleteVideoRouteFile(t, s, videoOwner, id, http.StatusNotFound)
	if len(exec.calls) != 0 {
		t.Fatal("undelivered upload reached the executor")
	}
}

type videoRouteViewer struct {
	codexvideo.Viewer
	uploads int
}

func (v *videoRouteViewer) Upload(_ context.Context, media []byte, model string) (string, error) {
	v.uploads++
	if !bytes.Equal(media, videoRouteMP4()) || model != videoRouteModel {
		return "", codexvideo.ErrUnsupported
	}
	return "fixture-ref", nil
}

func TestServerCodexVideoStopsAfterUpload(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
	}{
		{"cancel", 499},
		{"upstream-failure", http.StatusBadGateway},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, exec := newVideoRouteServer(t, true)
			registerVideoRouteAuth(t, s, &auth.Auth{
				ID: "video-route-backup", Attributes: map[string]string{"priority": "-1"},
				Metadata: map[string]any{"access_token": "fixture", "account_id": "backup"},
			})
			id := uploadVideoRouteFile(t, s, videoOwner, http.StatusOK)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			viewer := new(videoRouteViewer)
			exec.run = func(ctx context.Context, req core.Request) error {
				_, err := codexvideo.Run(ctx, req.Payload, viewer, func(payload []byte, turn *codexvideo.Turn) ([]byte, error) {
					if err := turn.Prepare(ctx, jsondoc.NewDoc(payload)); err != nil {
						return nil, err
					}
					if !codexvideo.UploadStarted(ctx) {
						t.Fatal("upload not marked as started")
					}
					if tc.status == 499 {
						cancel()
						select {
						case <-ctx.Done():
							return nil, ctx.Err()
						case <-time.After(3 * time.Second):
							t.Fatal("client cancellation did not reach the upload")
						}
					}
					return nil, &auth.Error{HTTPStatus: http.StatusBadGateway, Message: "fixture failure"}
				})
				return err
			}
			req := newVideoRouteRequest(ctx, http.MethodPost, "/v1/responses", videoOwner, "application/json", strings.NewReader(videoRoutePrompt(id)))
			w := httptest.NewRecorder()
			s.engine.ServeHTTP(w, req)
			if w.Code != tc.status || viewer.uploads != 1 || len(exec.calls) != 1 || exec.calls[0].authID != videoOAuthID {
				t.Fatalf("status=%d, want %d, uploads=%d, attempts=%d", w.Code, tc.status, viewer.uploads, len(exec.calls))
			}
			deleteVideoRouteFile(t, s, videoOwner, id, http.StatusOK)
		})
	}
}

func TestServerCodexVideoAuditBeforeCommit(t *testing.T) {
	s, _ := newVideoRouteServer(t, true)
	setAudit := func(keyword string, limit int64, reject bool) {
		t.Helper()
		next, err := config.Clone(s.currentConfig())
		if err != nil {
			t.Fatal(err)
		}
		next.RequestBodyAudit = config.RequestBodyAuditConfig{
			Enable: true, Keywords: []string{keyword}, MaxBodyBytes: limit, RejectOversize: reject,
			Error: config.RequestBodyAuditErrorConfig{StatusCode: 403, Message: "audit-rejection"},
		}
		if err = s.UpdateClients(next); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		word string
		cut  int
	}{{"AbCdEf", 3}, {"热重载", 1}, {"Éléphant", 4}, {"kelvin", 1}} {
		setAudit(tc.word, 0, false)
		form, kind := videoRouteUploadForm(t)
		// Cross the read window inside a keyword and, for multibyte cases,
		// a single UTF-8 character. Include a multipart epilogue.
		word := strings.ToUpper(tc.word)
		if tc.word == "kelvin" {
			word = "Kelvin"
		}
		form.WriteString(strings.Repeat("X", (32<<10)-form.Len()-tc.cut))
		form.WriteString(word)
		form.WriteString(strings.Repeat("X", 96<<10))
		w := videoRouteRequest(t, s, "POST", "/v1/files", videoOwner, kind, form, 403)
		if !strings.Contains(w.Body.String(), "audit-rejection") || gjson.GetBytes(w.Body.Bytes(), "id").Exists() || !gjson.ValidBytes(w.Body.Bytes()) {
			t.Fatalf("invalid audit failure: %s", w.Body.String())
		}
	}
	setAudit("absent", 64, true)
	uploadVideoRouteFile(t, s, videoOwner, 403)
	setAudit("test.mp4", 24, false)
	id := uploadVideoRouteFile(t, s, videoOwner, 200)
	deleteVideoRouteFile(t, s, videoOwner, id, 200)
	setAudit("test.mp4", 0, false)
	uploadVideoRouteFile(t, s, videoOwner, 403)
}
