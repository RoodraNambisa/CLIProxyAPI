package executor

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	fhttp "github.com/bogdanfinn/fhttp"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
)

func TestSmallUnknownImagePollBodyUnderPressure(t *testing.T) {
	const headroom = 64 << 10
	capacity := helps.ChatGPTWebImageMemorySnapshot().CapacityBytes
	unlock, err := helps.AcquireChatGPTWebImageMemory(t.Context(), capacity-headroom)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	before := helps.ChatGPTWebImageMemorySnapshot()
	for _, withLease := range []bool{false, true} {
		ctx := t.Context()
		if withLease {
			leases := helps.NewChatGPTWebImageMemoryLeaseSet()
			defer leases.Release()
			ctx = helps.WithChatGPTWebImageMemoryLeaseSet(ctx, leases)
		}
		for _, size := range []int{17, 4096, 16385, 1 << 20} {
			src := strings.Repeat("x", size)
			body := &chatGPTWebTrackedBody{Reader: strings.NewReader(src)}
			response := &fhttp.Response{Body: body, ContentLength: -1, Uncompressed: true, StatusCode: http.StatusOK}
			data, release, errRead := readChatGPTWebPollResponseBody(ctx, response, chatGPTWebMaxJSONBodyBytes)
			if !body.closed.Load() {
				t.Fatal("unclosed poll response")
			}
			if size > headroom/2 {
				var capacityErr *chatGPTWebImageMemoryCapacityError
				if !errors.As(errRead, &capacityErr) || release != nil || data != nil {
					t.Fatalf("growth crossed budget: %d %v", len(data), errRead)
				}
			} else {
				if errRead != nil || string(data) != src || release == nil {
					t.Fatalf("lease=%v size=%d: %v", withLease, size, errRead)
				}
				during := helps.ChatGPTWebImageMemorySnapshot()
				if during.ProcessingBytes-before.ProcessingBytes < int64(2*len(data)) || during.ProcessingBytes > capacity {
					t.Fatalf("undercharged or over capacity: %+v", during)
				}
				release()
				release()
			}
			after := helps.ChatGPTWebImageMemorySnapshot()
			if after.ProcessingBytes != before.ProcessingBytes || after.ProcessingTasks != before.ProcessingTasks {
				t.Fatalf("leaked on size %d: %v", size, after)
			}
		}
	}
}

func TestUnknownImagePollBodyBoundaries(t *testing.T) {
	for _, size := range []int{0, 4095, 4096, 4097, 8192, 8193} {
		source := bytes.Repeat([]byte("a"), size)
		response := &fhttp.Response{Body: io.NopCloser(bytes.NewReader(source)), ContentLength: -1, StatusCode: http.StatusOK}
		data, release, err := readChatGPTWebPollResponseBody(t.Context(), response, 8192)
		if size <= 8192 {
			if err != nil || !bytes.Equal(data, source) || release == nil {
				t.Fatalf("size=%d length=%d err=%v", size, len(data), err)
			}
			release()
		} else if err == nil || release != nil || data != nil {
			t.Fatal("over-limit response accepted")
		}
	}
}
