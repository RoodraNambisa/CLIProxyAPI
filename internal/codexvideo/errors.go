package codexvideo

import (
	"context"
	"errors"
	"net/http"

	"github.com/tidwall/gjson"
)

// upstreamStatus deliberately stores neither response bodies nor signed URLs.
// Only a rejected file creation may be retried with another account. After
// the PUT starts, even an ambiguous transport error is local to this request.
type upstreamStatus struct {
	code              int
	beforeUpload      bool
	modelUnavailable  bool
	viewerUnavailable bool
}

func (e upstreamStatus) StatusCode() int       { return e.code }
func (e upstreamStatus) IsRequestScoped() bool { return !e.beforeUpload }

// A configured continue rule must not replay an upload on another account.
func (e upstreamStatus) SkipAuthResult() bool { return !e.beforeUpload }
func (e upstreamStatus) IsRequestStop() bool  { return !e.beforeUpload }
func (e upstreamStatus) Error() string {
	if e.modelUnavailable {
		return "Codex video: model_not_found. Check the Codex client version and model access."
	}
	if e.viewerUnavailable {
		return "Codex video: video_view unavailable (video_view_unavailable). Use client-side frames with execution=client."
	}
	return "Codex video: " + http.StatusText(e.code)
}

func videoFailure(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if local, ok := errors.AsType[turnError](err); ok {
		return local
	}
	if status, ok := errors.AsType[upstreamStatus](err); ok {
		return status
	}
	if status, ok := errors.AsType[interface {
		error
		StatusCode() int
	}](err); ok {
		if code := status.StatusCode(); code >= 400 && code <= 599 {
			// Only retain the known error category, never untrusted model text,
			// error messages, the signed URL, or credentials.
			var rejected interface{ ResponseBody() []byte }
			unavailable := (code == http.StatusBadRequest || code == http.StatusNotFound) &&
				errors.As(err, &rejected) && gjson.GetBytes(rejected.ResponseBody(), "error.code").Str == "model_not_found"
			return upstreamStatus{code: code, modelUnavailable: unavailable}
		}
	}
	return upstreamStatus{code: http.StatusBadGateway}
}
