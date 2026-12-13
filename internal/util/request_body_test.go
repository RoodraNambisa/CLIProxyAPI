package util

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"strings"
	"sync"
	"testing"
	"testing/iotest"

	"github.com/gin-gonic/gin"
)

func TestReadRequestBodyLengthIsOnlyAHint(t *testing.T) {
	want := bytes.Repeat([]byte("fixture"), 10001)
	for _, hint := range []int64{-1, 0, 1, 512, 64 << 10, int64(len(want)), 16 << 20, math.MaxInt64} {
		reader := iotest.HalfReader(bytes.NewReader(want))
		got, err := ReadRequestBody(reader, hint)
		if err != nil || !bytes.Equal(got, want) || cap(got) > 2*len(want) {
			t.Fatalf("hint=%d: len=%d cap=%d err=%v", hint, len(got), cap(got), err)
		}
	}
	for _, end := range []error{io.EOF, context.Canceled, io.ErrUnexpectedEOF} {
		reader := io.MultiReader(bytes.NewReader(want), iotest.ErrReader(end))
		got, err := ReadRequestBody(iotest.DataErrReader(reader), int64(len(want)))
		if end == io.EOF {
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("final data with EOF: len=%d err=%v", len(got), err)
			}
		} else if !errors.Is(err, end) || got != nil {
			t.Fatalf("final error %v: len=%d err=%v", end, len(got), err)
		}
	}
}

func TestBufferedRequestBodyTransfersOnlyUnreadBytes(t *testing.T) {
	data := []byte("prefix-unread")
	body := NewBufferedRequestBody(data)
	if _, err := io.ReadFull(body, make([]byte, len("prefix-"))); err != nil {
		t.Fatal(err)
	}
	got, err := ReadRequestBody(body, int64(len(data)))
	if err != nil || string(got) != "unread" || &got[0] != &data[len("prefix-")] {
		t.Fatalf("remaining body was copied or changed: %q, %v", got, err)
	}
	if body.data != nil {
		t.Fatal("transferred body retained")
	}
	if _, err = body.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("transferred body readable: %v", err)
	}
}

func TestBufferedRequestBodyConcurrentReadAndClose(t *testing.T) {
	for range 64 {
		body := NewBufferedRequestBody([]byte("payload"))
		var group sync.WaitGroup
		start := make(chan struct{})
		var prefix [1]byte
		var n int
		var remaining []byte
		group.Go(func() { <-start; n, _ = body.Read(prefix[:]) })
		group.Go(func() { <-start; remaining, _ = ReadRequestBody(body, 7) })
		group.Go(func() { <-start; _ = body.Close() })
		close(start)
		group.Wait()
		combined := string(prefix[:n]) + string(remaining)
		if (combined != "" && combined != "p" && combined != "payload") || body.data != nil {
			t.Fatalf("duplicated or retained bytes: %q", combined)
		}
	}
}

func TestRequestBodyLogPolicyHandlesEscapedKeysAndClearsPrevious(t *testing.T) {
	c := &gin.Context{}
	prefix := `{"input":"` + strings.Repeat("x", 4096) + `",`
	for _, field := range []string{`"prompt_cache_key"`, `"\u0070rompt_cache_key"`, `"prompt\u005fcache_key"`} {
		policy := RegisterRequestBodyLogPolicy(c, []byte(prefix+field+`:"fixture-key"}`))
		if policy == nil || !policy.ProtectsKey("fixture-key") {
			t.Fatalf("key omitted for %s", field)
		}
		RegisterRequestBodyLogPolicy(c, []byte(prefix+`"other":true}`))
		if PromptCacheLogForGin(c) != nil {
			t.Fatal("absent key kept the previous policy")
		}
	}
}
