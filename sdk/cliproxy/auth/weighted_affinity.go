package auth

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"strings"
	"sync"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

const maxAffinityWeightEntries = 262144

// A pool retains numbers only. Credentials are already ordered by ID by the
// availability pass. Separate sets prevent borrowing from another priority,
// transport, caller allowlist or retry subset.
type weightedAffinityPool struct {
	mu               sync.Mutex
	weights, credits []int64
	total            int64
}
type weightedDebit struct {
	pool  *weightedAffinityPool
	index int
}

// The slot state machine permits one release before commit. Inverting the
// additive change retains other reservations regardless of settlement order.
func (d *weightedDebit) refund() {
	if d == nil {
		return
	}
	p := d.pool
	p.mu.Lock()
	for i, w := range p.weights {
		p.credits[i] -= w
	}
	p.credits[d.index] += p.total
	p.mu.Unlock()
}

func (s *WeightedRoundRobinSelector) affinityPool(provider, model string, opts core.Options, available []*Auth) *weightedAffinityPool {
	if requested, _ := opts.Metadata[core.RequestedModelMetadataKey].(string); strings.TrimSpace(requested) != "" {
		model = requested
	}
	hash := sha256.New()
	var buf [8]byte
	addNumber := func(n int64) { binary.LittleEndian.PutUint64(buf[:], uint64(n)); hash.Write(buf[:]) }
	addText := func(value string) { addNumber(int64(len(value))); hash.Write([]byte(value)) }
	addText(provider)
	addText(canonicalModelKey(model))
	addNumber(int64(authPriority(available[0])))
	for _, a := range available {
		addText(a.ID)
		addNumber(authWeight(a))
	}
	var key [32]byte
	hash.Sum(key[:0])
	s.mu.Lock()
	defer s.mu.Unlock()
	if pool := s.affinityPools[key]; pool != nil {
		return pool
	}
	limit := s.maxKeys
	if limit <= 0 {
		limit = 4096
	}
	if s.affinityPools == nil || len(s.affinityPools) >= limit || s.affinityEntries+len(available) > maxAffinityWeightEntries {
		s.affinityPools = make(map[[32]byte]*weightedAffinityPool)
		s.affinityEntries = 0
	}
	pool := &weightedAffinityPool{weights: make([]int64, len(available)), credits: make([]int64, len(available))}
	for i, a := range available {
		pool.weights[i] = authWeight(a)
		pool.total += pool.weights[i]
	}
	s.affinityPools[key] = pool
	s.affinityEntries += len(available)
	return pool
}

func (s *WeightedRoundRobinSelector) chooseAffinity(ctx context.Context, provider, model string, opts core.Options, available []*Auth, bound *Auth) (*Auth, *weightedDebit, error) {
	if err := schedulerContextError(ctx); err != nil {
		return nil, nil, err
	}
	if len(available) == 0 {
		return nil, nil, &Error{Code: "auth_unavailable", Message: "empty weighted pool"}
	}
	if len(available) == 1 {
		return available[0], nil, nil
	}
	p := s.affinityPool(provider, model, opts, available)
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := schedulerContextError(ctx); err != nil {
		return nil, nil, err
	}
	index := -1
	for i, a := range available {
		if bound != nil {
			if a.ID == bound.ID {
				index = i
				break
			}
		} else if index < 0 || p.credits[i]+p.weights[i] > p.credits[index]+p.weights[index] {
			index = i
		}
	}
	if index < 0 {
		return bound, nil, nil
	}
	if bound != nil {
		// Skip a whole sticky debit at the cap. Partial changes would bias the pool.
		for i, w := range p.weights {
			after := p.credits[i] + w
			if i == index {
				after -= p.total
			}
			if after > 32*p.total || after < -32*p.total {
				return bound, nil, nil
			}
		}
	}
	for i, w := range p.weights {
		p.credits[i] += w
	}
	p.credits[index] -= p.total
	return available[index], &weightedDebit{pool: p, index: index}, nil
}

func (s *SessionAffinitySelector) weightedSelection(ctx context.Context, provider, model string, opts core.Options, available []*Auth, weighted *WeightedRoundRobinSelector) (*Auth, func(), *weightedDebit, error) {
	var debit *weightedDebit
	cold := false
	selected, bind, err := s.pickWithPreparedFallbackDeferredBinding(ctx, provider, model, opts, available, func() (*Auth, error) {
		cold = true
		picked, d, errPick := weighted.chooseAffinity(ctx, provider, model, opts, available, nil)
		debit = d
		return picked, errPick
	})
	if !cold && err == nil && selected != nil {
		_, debit, err = weighted.chooseAffinity(ctx, provider, model, opts, available, selected)
	}
	return selected, bind, debit, err
}

func (s *SessionAffinitySelector) pickWeighted(ctx context.Context, provider, model string, opts core.Options, auths []*Auth, weighted *WeightedRoundRobinSelector) (*Auth, error) {
	available, err := getAvailableAuthsForContext(ctx, positiveWeightAuths(auths), provider, model, time.Now(), selectionAttemptFromMetadata(opts.Metadata))
	if err != nil {
		return nil, err
	}
	if s.acrossPriorities {
		if id := s.cachedAuthID(provider, model, opts, ctx); id != "" {
			if preferred, errPick := getAvailableAuthsForContextWithPreference(ctx, positiveWeightAuths(auths), provider, model, time.Now(), selectionAttemptFromMetadata(opts.Metadata), id); errPick == nil && len(preferred) == 1 && preferred[0].ID == id {
				tier := authPriority(preferred[0])
				available = nil
				for _, a := range auths {
					if authPriority(a) == tier && authWeight(a) > 0 {
						available = append(available, a)
					}
				}
				available, err = getAvailableAuthsForContext(ctx, available, provider, model, time.Now(), 0)
				if err != nil {
					return nil, err
				}
			}
		}
	}
	selected, bind, _, err := s.weightedSelection(ctx, provider, model, opts, available, weighted)
	if bind != nil && err == nil {
		bind()
	}
	return selected, err
}

func (r *weightedRequestReservation) weightedSelector(ctx context.Context, priority int) *WeightedRoundRobinSelector {
	if _, ok := r.manager.selectorForContext(ctx).(*SessionAffinitySelector); !ok || r.manager.routingStrategyForPriority(priority, ctx) != schedulerStrategyWeightedRoundRobin {
		return nil
	}
	weighted, _ := r.manager.legacyPrioritySelector(priority, schedulerStrategyWeightedRoundRobin, 1, ctx).(*WeightedRoundRobinSelector)
	return weighted
}
func (r *weightedRequestReservation) pick(ctx context.Context, provider, model string, available []*Auth) (*Auth, error) {
	selector := r.manager.selectorForContext(ctx)
	if len(available) > 0 {
		if weighted := r.weightedSelector(ctx, authPriority(available[0])); weighted != nil {
			selected, _, debit, err := selector.(*SessionAffinitySelector).weightedSelection(ctx, provider, model, r.options, available, weighted)
			r.debit = debit
			return selected, err
		}
	}
	return r.manager.pickAvailableAuthWithPriorityPolicy(ctx, provider, selectionArgForSelector(selector, model), r.options, available, r.acquire)
}

func (r *weightedRequestReservation) chargeAcross(ctx context.Context, provider, model string, bound *Auth, candidates []*Auth, allowed func(*Auth) bool) {
	priority := authPriority(bound)
	weighted := r.weightedSelector(ctx, priority)
	if weighted == nil {
		return
	}
	pool := make([]*Auth, 0, len(candidates))
	for _, a := range candidates {
		if authPriority(a) != priority || authWeight(a) <= 0 || !allowed(a) || shouldPreferCodexWebsocket(ctx, provider) && authWebsocketsEnabled(a) != authWebsocketsEnabled(bound) {
			continue
		}
		if blocked, _, _ := isAuthBlockedForModel(a, r.manager.modelResolver().selectionModelForAuth(a, model), r.now); !blocked {
			pool = append(pool, a)
		}
	}
	sort.Slice(pool, func(i, j int) bool { return pool[i].ID < pool[j].ID })
	_, r.debit, _ = weighted.chooseAffinity(ctx, provider, model, r.options, pool, bound)
}

func (m *Manager) trackWeightedSessionPin(ctx context.Context, id string) bool {
	if id == "" {
		return false
	}
	if _, ok := m.selectorForContext(ctx).(*SessionAffinitySelector); !ok {
		return false
	}
	m.mu.RLock()
	a := m.credentials.get(id)
	enabled := a != nil && m.routingStrategyForPriority(authPriority(a), ctx) == schedulerStrategyWeightedRoundRobin
	m.mu.RUnlock()
	return enabled
}
