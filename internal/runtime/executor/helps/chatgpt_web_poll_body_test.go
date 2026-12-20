package helps

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"testing/iotest"
)

func TestWebPollGrowthAndShortReads(t *testing.T) {
	for _, size := range []int{0, 4095, 4096, 4097, 8192, 8193, 12000, 12001} {
		input := bytes.Repeat([]byte{'x'}, size)
		var held int
		got, err := ReadWebPollBytes(t.Context(), iotest.DataErrReader(iotest.HalfReader(bytes.NewReader(input))), 12000, func(n int) error { held += n; return nil })
		if held > 12000 || size == 4096 && held != 4096 || size == 8192 && held != 8192 {
			t.Fatalf("size=%d reserved=%d", size, held)
		}
		if size > 12000 {
			if !errors.Is(err, ErrWebPollBodyTooLarge) || got != nil {
				t.Fatal("missed overflow")
			}
		} else if err != nil || !bytes.Equal(got, input) || held != cap(got) {
			t.Fatalf("size=%d held=%d err=%v", size, held, err)
		}
	}
}
func TestWebPollReturnsReadAndReservationErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	refused := errors.New("refused")
	payload := bytes.Repeat([]byte("a"), 5000)
	input := bytes.NewReader(payload)
	_, err := ReadWebPollBytes(ctx, input, 6000, func(n int) error {
		if n != 4096 {
			return refused
		}
		return nil
	})
	if !errors.Is(err, refused) || input.Len() != 5000-4097 {
		t.Fatalf("continued reading after refusal: %v, remaining=%d", err, input.Len())
	}
	_, err = ReadWebPollBytes(ctx, iotest.ErrReader(io.ErrUnexpectedEOF), 42, func(int) error { return nil })
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("masked read error: %v", err)
	}
	_, err = ReadWebPollBytes(ctx, input, 6000, func(int) error { cancel(); return nil })
	if !errors.Is(err, context.Canceled) || input.Len() != 5000-4097 {
		t.Fatalf("read after cancellation: %v", err)
	}
}
