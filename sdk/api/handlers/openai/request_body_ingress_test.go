package openai

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
)

func TestOpenAIRequestBodyRespectsWrappedReadersAndLateErrors(t *testing.T) {
	for _, tc := range []struct {
		name    string
		reader  io.ReadCloser
		want    string
		wantErr error
	}{
		{"wrapped", io.NopCloser(io.LimitReader(util.NewBufferedRequestBody([]byte("abcd")), 2)), "ab", nil},
		{"overflow", util.NewBufferedRequestBody([]byte("abcde")), "", &http.MaxBytesError{Limit: 4}},
		{"canceled", io.NopCloser(io.MultiReader(strings.NewReader("ab"), iotest.ErrReader(context.Canceled))), "", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", tc.reader)
			c.Request.ContentLength = 2
			got, err := readOpenAIJSONRequestBodyWithLimit(c, 4)
			if string(got) != tc.want || c.Request.Body != http.NoBody || c.Request.ContentLength != 0 {
				t.Fatalf("body=%q err=%v, reader=%T", got, err, c.Request.Body)
			}
			if openAIJSONRequestTooLarge(tc.wantErr) {
				var overflow *http.MaxBytesError
				if !errors.As(err, &overflow) || overflow.Limit != 4 {
					t.Fatalf("wrong overflow error: %v", err)
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err=%v want %v", err, tc.wantErr)
			}
		})
	}
}

func TestOpenAIRequestBodyZstdReadsPastFirstFrame(t *testing.T) {
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	first, second := bytes.Repeat([]byte("a"), 4096), bytes.Repeat([]byte("b"), 1024)
	plain := bytes.Join([][]byte{first, second}, nil)
	frames := encoder.EncodeAll(second, encoder.EncodeAll(first, nil))
	corrupt := bytes.Clone(frames)
	corrupt[len(corrupt)-1] ^= 1
	for _, tc := range []struct {
		name, encoding string
		wire           []byte
		limit          int64
		status         int
	}{
		{"exact", "zstd", frames, 5120, 200},
		{"stacked", "zstd, identity, zstd", encoder.EncodeAll(frames, nil), 5120, 200},
		{"cumulative-limit", "zstd", frames, 5119, 413},
		{"bad-final-checksum", "zstd", corrupt, 5120, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(tc.wire))
			c.Request.Header.Set("Content-Encoding", tc.encoding)
			got, errRead := readOpenAIJSONRequestBodyWithLimit(c, tc.limit)
			if (errRead == nil) != (tc.status == 200) || openAIJSONRequestTooLarge(errRead) != (tc.status == 413) ||
				(errRead == nil && !bytes.Equal(got, plain)) || c.Request.Body != http.NoBody {
				t.Fatalf("len=%d, err=%v, reader=%T", len(got), errRead, c.Request.Body)
			}
		})
	}
}

func TestChatBodyFormatPresence(t *testing.T) {
	for input, want := range map[string]bool{
		`{"messages":null,"input":"fixture"}`:           false,
		`{"m\u0065ssages":[],"instructions":"fixture"}`: false,
		`{"nested":{"messages":[]},"input":[]}`:         true,
		`{"instructions":null}`:                         true,
		`{"nested":{"input":[]}}`:                       false,
		"":                                              false,
	} {
		if shouldTreatAsResponsesFormat([]byte(input)) != want {
			t.Fatalf("wrong format for %q", input)
		}
	}
}

func TestChatBodyReadReportsLateCancellation(t *testing.T) {
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		io.MultiReader(strings.NewReader("{}"), iotest.ErrReader(context.Canceled)))
	c.Request.ContentLength = 2
	(&OpenAIAPIHandler{}).ChatCompletions(c)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), context.Canceled.Error()) {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body)
	}
}

func TestOpenAIRequestBodyNilReader(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = &http.Request{Method: http.MethodPost}
	if _, err := readOpenAIJSONRequestBodyWithLimit(c, 4); err == nil || c.Request.Body != http.NoBody {
		t.Fatalf("missing body: err=%v reader=%T", err, c.Request.Body)
	}
}
