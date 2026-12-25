package chatgptweb

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcontract"
)

// A slow resolver may outlive the caller. Do not start a protocol step
// after cancellation, even when resolution returns a usable snapshot.
func TestLoginCancellationBeforeAndDuringRegionLookup(t *testing.T) {
	for _, preCanceled := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		var lookups, headers, requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		t.Cleanup(server.Close)
		service := NewService(Options{
			AuthBaseURL: server.URL, SessionBaseURL: server.URL, SentinelBaseURL: server.URL,
			ResolveBrowserRegion: func(context.Context, string, Persona) BrowserRegionSnapshot {
				lookups.Add(1)
				cancel()
				return BrowserRegionSnapshot{}
			},
		}, func(_ sentinelcontract.LoginTransport, settings sentinelcontract.LoginOptions) (sentinelcontract.LoginSession, error) {
			headers.Add(1)
			return nil, errors.New("unexpected login step")
		})
		if preCanceled {
			cancel()
		}
		input := LoginInput{Email: "person@example.com", Password: "fixture"}
		_, err := service.Login(ctx, input)
		cancel()
		if !errors.Is(err, context.Canceled) || headers.Load() != 0 || requests.Load() != 0 {
			t.Fatalf("pre-canceled=%v: canceled=%v, headers=%d, requests=%d", preCanceled, errors.Is(err, context.Canceled), headers.Load(), requests.Load())
		}
		if preCanceled && lookups.Load() != 0 || !preCanceled && lookups.Load() != 1 {
			t.Errorf("unexpected lookups: %d", lookups.Load())
		}
	}
}

func TestLoginConcurrentRegionSnapshots(t *testing.T) {
	type regionKey struct{}
	var lookups, seen atomic.Int32
	s := NewService(Options{
		ResolveBrowserRegion: func(ctx context.Context, _ string, _ Persona) BrowserRegionSnapshot {
			lookups.Add(1)
			return BrowserRegionSnapshot{OverrideLanguage: true, Language: ctx.Value(regionKey{}).(string)}
		},
	}, func(_ sentinelcontract.LoginTransport, settings sentinelcontract.LoginOptions) (sentinelcontract.LoginSession, error) {
		seen.Add(1)
		if l := settings.Locale; l == nil || l.Language != settings.DeviceID {
			t.Error("browser settings came from a different login")
		}
		return nil, errors.New("stop before network")
	})
	var wg sync.WaitGroup
	const runs = 24
	for i := range runs {
		language := []string{"ja-JP", "en-US"}[i%2]
		wg.Go(func() {
			ctx := context.WithValue(t.Context(), regionKey{}, language)
			cred := &Credential{
				DeviceID: language, Email: "person@example.com", Password: "fixture",
				Cookies: []Cookie{{Name: "fixture", Value: "unchanged", Host: "example.com", Path: "/"}},
			}
			before := cred.Clone()
			got, err := s.Login(ctx, LoginInput{Credential: cred})
			if failure, ok := AsAuthError(err); !ok || failure.Code != "sentinel_initialization_failed" {
				t.Errorf("unexpected failure before header factory: %v", err)
			}
			if err == nil || got == nil || got == cred || !reflect.DeepEqual(cred, before) {
				t.Error("login did not isolate its working copy")
			}
		})
	}
	wg.Wait()
	if lookups.Load() != runs || seen.Load() != runs {
		t.Fatalf("lookups=%d, steps=%d, want %d each", lookups.Load(), seen.Load(), runs)
	}
}

func TestLoginDeadlineBeforeAcquisition(t *testing.T) {
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Minute))
	defer cancel()
	s := newTestWebService(Options{})
	_, err := s.Login(ctx, LoginInput{Email: "person@example.com", Password: "fixture"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost the parent deadline: %v", err)
	}
}

func TestLoginProviderOverrideBelongsToOneOperation(t *testing.T) {
	base, override := errors.New("default provider"), errors.New("request provider")
	stop := func(reason error) sentinelcontract.LoginFactory {
		return func(sentinelcontract.LoginTransport, sentinelcontract.LoginOptions) (sentinelcontract.LoginSession, error) {
			return nil, reason
		}
	}
	s := NewService(Options{}, stop(base))
	input := LoginInput{Email: "person@example.com", Password: "fixture"}
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Go(func() {
			current := input
			want := base
			if i%2 == 0 {
				current.NewLoginSession = stop(override)
				want = override
			}
			_, err := s.Login(t.Context(), current)
			if !errors.Is(err, want) {
				t.Errorf("attempt %d did not use its own provider", i)
			}
		})
	}
	wg.Wait()
	if _, err := s.Login(t.Context(), input); !errors.Is(err, base) {
		t.Fatal("request changed the default provider")
	}
}

func TestMissingLoginProviderCannotStartAnAccount(t *testing.T) {
	for _, factory := range []sentinelcontract.LoginFactory{nil, func(sentinelcontract.LoginTransport, sentinelcontract.LoginOptions) (sentinelcontract.LoginSession, error) {
		return nil, nil
	}} {
		s := NewService(Options{}, factory)
		got, err := s.Login(t.Context(), LoginInput{Email: "person@example.com", Password: "fixture"})
		if got != nil || !errors.Is(err, sentinelcontract.ErrComputeUnavailable) {
			t.Fatal("missing provider did not stop the attempt")
		}
	}
}
