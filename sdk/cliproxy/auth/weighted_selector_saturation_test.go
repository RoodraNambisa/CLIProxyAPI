package auth

import (
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// Keep the original rescan-and-remove rule as a small-pool oracle. The
// reservation order matters even on failure, and rejection removes by ID.
func pickWeightedByRescanning(s *smoothWeightedState, pool []*Auth, accept func(*Auth) bool) *Auth {
	s.prepare(authWeightVector(pool))
	for len(pool) > 0 {
		var picked *Auth
		var best int64
		for _, candidate := range pool {
			if weight := authWeight(candidate); weight > 0 {
				score := saturatingAddInt64(s.current[candidate.ID], weight)
				if picked == nil || score > best {
					picked, best = candidate, score
				}
			}
		}
		if picked == nil {
			return nil
		}
		if accept == nil || accept(picked) {
			s.commit(pool, picked.ID)
			return picked
		}
		for i, candidate := range pool {
			if candidate.ID == picked.ID {
				pool = slices.Delete(pool, i, i+1)
				break
			}
		}
	}
	return nil
}

func TestWeightedSelectorSaturationDifferential(t *testing.T) {
	rng := rand.New(rand.NewPCG(211, 1213))
	pool := make([]*Auth, 48)
	for i := range pool {
		pool[i] = weightedTestAuth(strconv.Itoa(i), 1+rng.IntN(5))
	}
	var got, want smoothWeightedState
	for step := range 1500 {
		if step%17 == 0 {
			pool[rng.IntN(len(pool))].Attributes[AttributeWeight] = strconv.Itoa(rng.IntN(7))
		}
		rng.Shuffle(len(pool), func(i, j int) { pool[i], pool[j] = pool[j], pool[i] })
		available := slices.Clone(pool[:rng.IntN(len(pool)+1)])
		if step%5 == 0 && len(available) > 0 {
			available = append(available, weightedTestAuth(available[0].ID, 9))
		}
		reject := rng.IntN(len(available) + 1)
		switch step % 7 {
		case 0:
			reject = len(available)
		case 1:
			reject = 0
		case 2:
			reject = 1
		case 3:
			reject = 2
		}
		record := func(order *[]*Auth) func(*Auth) bool {
			return func(a *Auth) bool {
				*order = append(*order, a)
				return len(*order) > reject
			}
		}
		var tried, expected []*Auth
		try, check := record(&tried), record(&expected)
		if step%19 == 0 {
			try, check = nil, nil
		}
		picked := got.pickAccepted(slices.Clone(available), try)
		reference := pickWeightedByRescanning(&want, available, check)
		if picked != reference || !slices.Equal(tried, expected) || !reflect.DeepEqual(got, want) {
			t.Fatalf("step %d, reject %d: picked %p vs %p, attempts %v vs %v, credits %v vs %v, weights %v vs %v",
				step, reject, picked, reference, tried, expected, got.current, want.current, got.weights, want.weights)
		}
	}
}

func TestWeightedSelectorSaturationStableTies(t *testing.T) {
	pool := []*Auth{
		weightedTestAuth("z", 8), weightedTestAuth("y", 7),
		weightedTestAuth("b", 5), weightedTestAuth("a", 3),
		weightedTestAuth("c", 1),
	}
	state := smoothWeightedState{current: map[string]int64{
		"z": math.MaxInt64, "y": math.MaxInt64 - 1, "b": math.MaxInt64 - 2,
		"a": math.MaxInt64 - 3, "c": math.MinInt64,
	}}
	before := state.clone()
	attempts := 0
	accept := func(a *Auth) bool {
		if attempts >= 5 || a != pool[attempts] {
			t.Fatalf("attempt %d: unexpected candidate %q", attempts, a.ID)
		}
		attempts++
		return false
	}
	if picked := state.pickAccepted(slices.Clone(pool), accept); picked != nil || attempts != 5 || !reflect.DeepEqual(state.current, before.current) {
		t.Fatalf("full pool: attempts=%d, credits=%v", attempts, state.current)
	}
	attempts = 0
	picked := state.pickAccepted(slices.Clone(pool), func(a *Auth) bool {
		accept(a)
		return attempts == 4
	})
	before.current["a"] = math.MaxInt64 - 4
	before.current["c"] = math.MinInt64 + 1
	if picked != pool[3] || !reflect.DeepEqual(state.current, before.current) {
		t.Fatalf("late success: picked=%p, credits=%v", picked, state.current)
	}
}

func TestWeightedSelectorSaturationDuplicateID(t *testing.T) {
	pool := []*Auth{
		weightedTestAuth("x", 1), weightedTestAuth("b", 8),
		weightedTestAuth("c", 7), weightedTestAuth("x", 3),
		weightedTestAuth("a", 3), weightedTestAuth("disabled", 0),
	}
	// Rejecting the later x removes the earlier x. The winning occurrence
	// still precedes a on the tie and must be tried again before a.
	want := []*Auth{pool[1], pool[2], pool[3], pool[3]}
	var tried []*Auth
	var state smoothWeightedState
	picked := state.pickAccepted(slices.Clone(pool), func(a *Auth) bool {
		tried = append(tried, a)
		return len(tried) == len(want)
	})
	if picked != pool[3] || !slices.Equal(tried, want) || !reflect.DeepEqual(state.current, map[string]int64{"x": -3, "a": 3}) {
		t.Fatalf("picked=%p, attempts=%v, credits=%v", picked, tried, state.current)
	}
}

func TestWeightedSelectorSaturationConcurrent(t *testing.T) {
	pool := make([]*Auth, 24)
	for i := range pool {
		pool[i] = weightedTestAuth(strconv.Itoa(i), 1+i%5)
	}
	original := slices.Clone(pool)
	pick := func(selector *WeightedRoundRobinSelector, full bool) {
		attempts := 0
		picked, err := selector.pickAccepted(t.Context(), "codex", "model", core.Options{}, pool, func(*Auth) bool {
			attempts++
			return !full && attempts == 7
		})
		if full && (picked != nil || err == nil || attempts != len(pool)) {
			t.Errorf("full pool: attempts=%d, picked=%p, err=%v", attempts, picked, err)
		}
		if !full && (picked == nil || err != nil || attempts != 7) {
			t.Errorf("late success: attempts=%d, picked=%p, err=%v", attempts, picked, err)
		}
	}

	// Interleaving failed reservations must leave the same credits as
	// serializing just the successes, regardless of goroutine order.
	var shared, serial WeightedRoundRobinSelector
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 16 {
				pick(&shared, true)
				pick(&shared, false)
			}
		})
	}
	for range 4 * 16 {
		pick(&serial, false)
	}
	wg.Wait()
	if !slices.Equal(pool, original) || !reflect.DeepEqual(shared.states, serial.states) {
		t.Fatal("interleaved rejections changed the input or weighted state")
	}
}

func BenchmarkWeightedSelectorSaturation(b *testing.B) {
	for _, size := range []int{10_000, 100_000} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			pool := make([]*Auth, size)
			for i := range pool {
				pool[i] = &Auth{ID: strconv.Itoa(i)}
			}
			for _, tc := range []struct {
				name   string
				reject int
				mixed  bool
			}{
				{"available", 0, false},
				{"one_rejection", 1, false},
				{"full", size, false},
				{"mixed_credits_last_available", size - 1, true},
				{"mixed_credits_full", size, true},
			} {
				b.Run(tc.name, func(b *testing.B) {
					var state smoothWeightedState
					state.prepare(authWeightVector(pool))
					if tc.mixed {
						rng := rand.New(rand.NewPCG(211, 1213))
						for _, a := range pool {
							state.current[a.ID] = rng.Int64N(int64(size)) - int64(size)/2
						}
					}
					candidates := make([]*Auth, size)
					attempts := 0
					accept := func(*Auth) bool {
						attempts++
						return attempts > tc.reject
					}
					b.ReportAllocs()
					for b.Loop() {
						copy(candidates, pool)
						attempts = 0
						picked := state.pickAccepted(candidates, accept)
						if attempts != min(size, tc.reject+1) || (picked == nil) != (tc.reject == size) {
							b.Fatalf("attempts=%d, picked=%v", attempts, picked != nil)
						}
					}
				})
			}
		})
	}
}
