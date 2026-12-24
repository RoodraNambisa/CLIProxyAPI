package antigravity

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestOnboardCancellationStopsBetweenPolls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		auth := NewAntigravityAuth(nil, &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
			calls++
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		})})
		done := make(chan error, 1)
		go func() { _, err := auth.OnboardUser(ctx, "fixture", "example"); done <- err }()
		synctest.Wait()
		started := time.Now()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || calls != 1 || time.Since(started) != 0 {
			t.Fatalf("polling after cancellation: calls=%d delay=%s err=%v", calls, time.Since(started), err)
		}
	})
}
