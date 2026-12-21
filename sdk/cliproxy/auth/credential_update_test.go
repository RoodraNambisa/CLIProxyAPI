package auth

import (
	"context"
	"errors"
	"testing"
	"time"
)

type interruptedUpdateStore struct {
	publicationStore
	failure error
}

func (s *interruptedUpdateStore) Save(ctx context.Context, a *Auth) (string, error) {
	if s.failure != nil {
		panic(s.failure)
	}
	return s.publicationStore.Save(ctx, a)
}

func TestConditionalUpdateReleasesLocksAfterStorePanic(t *testing.T) {
	for _, background := range []bool{false, true} {
		branch := "request"
		if background {
			branch = "background"
		}
		t.Run(branch, func(t *testing.T) {
			store := &interruptedUpdateStore{}
			m := NewManager(store, nil, nil)
			a, err := m.Register(t.Context(), &Auth{ID: "same", Provider: "test", Metadata: map[string]any{"note": "before"}})
			if err != nil {
				t.Fatal(err)
			}
			run := func(ctx context.Context) (*Auth, error) {
				update := a.Clone()
				update.Metadata["note"] = "after"
				if background {
					return m.applyRefreshedAuth(ctx, a, a, update, time.Time{})
				}
				return m.installPreparedRequestAuth(ctx, a, update, false)
			}
			store.failure = errors.New("simulated store interruption")
			func() {
				defer func() {
					if recovered := recover(); recovered != store.failure {
						t.Errorf("unexpected recovery: %v", recovered)
					}
				}()
				_, _ = run(t.Context())
			}()
			if current, _ := m.GetByID(a.ID); current == nil || current.Metadata["note"] != "before" || current.installationID != a.installationID {
				t.Fatal("interrupted write was published")
			}
			store.failure = nil
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()
			updated, err := run(ctx)
			if err != nil || updated == nil || updated.Metadata["note"] != "after" {
				t.Fatalf("interrupted storage blocked the next commit: %v", err)
			}
		})
	}
}

func BenchmarkConditionalCredentialPublication(b *testing.B) {
	for _, background := range []bool{false, true} {
		branch := "Request"
		if background {
			branch = "Background"
		}
		for _, observed := range []bool{false, true} {
			name := branch
			if observed {
				name += "/Observer"
			} else {
				name += "/NoObserver"
			}
			b.Run(name, func(b *testing.B) {
				ctx := WithSkipPersist(b.Context())
				m := NewManager(nil, nil, nil)
				if observed {
					m.AddHook(updateBenchmarkObserver{})
				}
				a, err := m.Register(ctx, &Auth{ID: "row", Provider: "test", Metadata: map[string]any{"note": "sample"}})
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					update := a.Clone()
					if background {
						a, err = m.applyRefreshedAuth(ctx, a, a, update, time.Time{})
					} else {
						a, err = m.installPreparedRequestAuth(ctx, a, update, false)
					}
					if err != nil || a == nil {
						b.Fatal("commit failed", err)
					}
				}
			})
		}
	}
}

type updateBenchmarkObserver struct{ NoopHook }

func (updateBenchmarkObserver) OnAuthUpdated(_ context.Context, a *Auth) {
	if a == nil || a.ID != "row" {
		panic("invalid update")
	}
}
