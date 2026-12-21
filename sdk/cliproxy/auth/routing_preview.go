package auth

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// Preview conditions are evaluated against a new request, never an in-progress retry.
type RoutingPreviewQuery struct {
	Compare   bool            `json:"compare,omitempty"`
	Provider  string          `json:"provider"`
	Model     string          `json:"model"`
	Websocket bool            `json:"websocket"`
	KeyID     string          `json:"key_id"`
	Binding   string          `json:"binding"`
	Draft     []RoutingChange `json:"draft"`
}

type RoutingChange struct {
	Index    string `json:"auth_index"`
	Revision string `json:"revision"`
	Priority *int   `json:"priority,omitempty"`
	Weight   *int   `json:"weight,omitempty"`
}

var (
	ErrRoutingChanged = errors.New("credential or routing policy changed")
	ErrRoutingKey     = errors.New("unknown client key reference")
	ErrRoutingBinding = errors.New("session binding expired or incompatible")
	ErrRoutingDraft   = errors.New("invalid or duplicate credential change")
)

type RoutingPreview struct {
	Before             *RoutingPreview     `json:"-"`
	Model              string              `json:"model"`
	Models             []string            `json:"models"`
	ClientTier         bool                `json:"client_tier"`
	AsOf               time.Time           `json:"as_of"`
	Providers          []string            `json:"providers"`
	Keys               []RoutingKeyOption  `json:"keys"`
	Key                *admission.Snapshot `json:"key,omitempty"`
	KeyBlock           string              `json:"key_block,omitempty"`
	KeyQueue           bool                `json:"key_queue,omitempty"`
	Strategy           string              `json:"strategy"`
	Affinity           bool                `json:"affinity"`
	Strict             bool                `json:"strict"`
	Across             bool                `json:"across_priorities"`
	BoundIndex         string              `json:"bound_index,omitempty"`
	BindingState       string              `json:"binding_state,omitempty"`
	WebsocketPreferred bool                `json:"websocket_preferred"`
	First              *int                `json:"first_priority"`
	Candidates         int                 `json:"candidates"`
	Total              int                 `json:"total"`
	Available          int                 `json:"available"`
	Priorities         []*RoutingLayer     `json:"priorities"`
}

type RoutingKeyOption struct {
	ID   string `json:"id"`
	Name string `json:"name,omitempty"`
}

type RoutingLayer struct {
	LimitOverrides    int                   `json:"limit_overrides,omitempty"`
	TierApplicable    int                   `json:"tier_applicable"`
	TierCounts        map[string]int        `json:"tier_counts,omitempty"`
	TierExceptions    int                   `json:"tier_exceptions,omitempty"`
	Priority          int                   `json:"priority"`
	Strategy          string                `json:"strategy"`
	StrategySource    string                `json:"strategy_source"`
	Tier              string                `json:"service_tier"`
	TierSource        string                `json:"tier_source"`
	Override          bool                  `json:"override"`
	Sessions          int                   `json:"sessions"`
	Slots             int64                 `json:"concurrency_slots"`
	Unlimited         int                   `json:"unlimited_concurrency"`
	Remaining         int64                 `json:"requests_remaining"`
	UnlimitedRequests int                   `json:"unlimited_requests"`
	RPM               int64                 `json:"rpm_60s"`
	MaxRetries        int                   `json:"max_retry_credentials"`
	RequestLimit      int                   `json:"request_limit"`
	WindowMinutes     int                   `json:"window_minutes"`
	Concurrency       int                   `json:"concurrency_limit"`
	FillRange         int                   `json:"fill_range,omitempty"`
	FillRPM           int                   `json:"fill_rpm,omitempty"`
	Spillover         bool                  `json:"spillover"`
	Queue             config.AdmissionQueue `json:"queue"`
	Queued            int                   `json:"queued"`
	Active            int                   `json:"active"`
	Total             int                   `json:"total"`
	Available         int                   `json:"available"`
	Candidates        int                   `json:"candidates"`
	Reasons           map[string]int        `json:"reasons"`
	Earliest          int64                 `json:"earliest_retry_ms,omitempty"`
	// Only the management page requested by the caller may be encoded.
	Rows []*RoutingRow `json:"-"`
}

type RoutingRow struct {
	WeightEditable    bool   `json:"weight_editable"`
	Pool              int    `json:"pool_size,omitempty"`
	ReadyModels       int    `json:"pool_ready,omitempty"`
	Sessions          int    `json:"sessions"`
	RPM               int64  `json:"rpm_60s"`
	RequestSource     string `json:"request_source"`
	ConcurrencySource string `json:"concurrency_source"`
	Rule              int    `json:"exclusion_rule,omitempty"`
	Index             string `json:"auth_index"`
	Name              string `json:"name"`
	Provider          string `json:"provider"`
	Kind              string `json:"kind"`
	Revision          string `json:"revision,omitempty"`
	Priority          int    `json:"priority"`
	Weight            int64  `json:"weight"`
	FillPosition      uint64 `json:"fill_position,omitempty"`
	Websocket         bool   `json:"websocket"`
	Candidate         bool   `json:"candidate"`
	legacyRPM         bool
	filteredMember    bool
	providerMember    bool
	Reason            string `json:"reason,omitempty"`
	RetryAt           int64  `json:"retry_at_ms,omitempty"`
	Active            int    `json:"active"`
	Concurrency       int    `json:"concurrency_limit"`
	Used              int    `json:"window_used"`
	Limit             int    `json:"request_limit"`
	Minutes           int    `json:"window_minutes"`
	Tier              string `json:"service_tier,omitempty"`
	TierSource        string `json:"tier_source,omitempty"`
	// Retained only during computation, cleared before publication.
	rank    uint64
	sortKey string
}

type previewScope struct {
	routes       modelResolver
	availability registry.ClientModelAvailability
	sharedQueues map[int]int
	*RoutingPreview
	manager         *Manager
	cfg             *config.Config
	policy          *routingRequestPolicy
	ctx             context.Context
	query           RoutingPreviewQuery
	layers          map[int]*RoutingLayer
	groups          map[string]struct{}
	key             *config.APIKeyGroup
	bindings        map[string]int
	images          map[string]bool
	rules           []previewExclusion
	selector        *SessionAffinitySelector
	pools           map[previewPoolKey][]string
	bindingProvider string
}

func strategyLabel(strategy schedulerStrategy) string {
	switch strategy {
	case schedulerStrategyRoundRobin:
		return "round-robin"
	case schedulerStrategyFillFirst:
		return "fill-first"
	case schedulerStrategyRandom:
		return "random"
	case schedulerStrategyWeightedRoundRobin:
		return "weighted-round-robin"
	}
	return "custom"
}

func (p *previewScope) layer(priority int) *RoutingLayer {
	if layer := p.layers[priority]; layer != nil {
		return layer
	}
	r := p.policy
	s := p.manager.scheduler
	s.mu.RLock()
	limits := s.requestLimitPolicyForPriorityLocked(priority)
	s.mu.RUnlock()
	l := &RoutingLayer{Priority: priority, Strategy: strategyLabel(r.strategyForPriority(priority)), StrategySource: "global",
		Tier: r.serviceTier, TierSource: "global", MaxRetries: p.cfg.MaxRetryCredentials, Queue: r.queue, Spillover: r.spilloverEnabled(priority),
		RequestLimit: limits.limit, WindowMinutes: limits.windowMinutes, Concurrency: limits.concurrency,
		Reasons: make(map[string]int)}
	if _, ok := r.strategies[priority]; ok {
		l.StrategySource = "priority"
	}
	if tier := r.priorityTiers[priority]; tier != "" {
		l.Tier, l.TierSource = tier, "priority"
	}
	if !config.ExplicitServiceTierPolicy(l.Tier) {
		l.Tier, l.TierSource = "", "payload"
	}
	if value, ok := r.priorityMaxRetries[priority]; ok {
		l.MaxRetries = value
	}
	if queue, ok := r.priorityQueues[priority]; ok {
		l.Queue = queue
	}
	if l.Strategy == "fill-first" {
		l.FillRange = r.rangeForPriority(priority)
		l.FillRPM = r.rpmForPriority(priority)
	}
	if c := p.manager.admission; c != nil && c.Queue != nil {
		if queued, ok := p.sharedQueues[priority]; ok {
			l.Queued = queued
		} else {
			l.Queued, _ = c.Queue.Counts(admissionRouteGroup(priority))
			if p.sharedQueues != nil {
				p.sharedQueues[priority] = l.Queued
			}
		}
	}
	p.layers[priority] = l
	p.Priorities = append(p.Priorities, l)
	return l
}

// BeginRoutingPublication brackets a multi-component hot reload. A model or
// policy update may be visible to the scheduler before the matching catalog
// and management settings are available. Normal selection stays lock-free.
func (m *Manager) BeginRoutingPublication() func() {
	m.routingPublications.Add(1)
	return sync.OnceFunc(func() { m.routingPublications.Add(-1) })
}

// PreviewRouting projects the immutable scheduler inputs and live limit counters.
// It never calls Pick, creates a model shard, advances a cursor or reserves capacity.
func (m *Manager) PreviewRouting(ctx context.Context, q RoutingPreviewQuery, now time.Time) (*RoutingPreview, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	q.Provider = strings.ToLower(strings.TrimSpace(q.Provider))
	q.Model = canonicalModelKey(q.Model)
	if q.Websocket {
		ctx = core.WithDownstreamWebsocket(ctx)
	}
	// Configuration publishes multiple indexes before swapping the policy.
	// Decline a mixed view without taking the hot reload mutex during a scan.
	epoch := m.routingEpoch.Load()
	if epoch&1 != 0 || m.routingPublications.Load() != 0 {
		return nil, ErrRoutingChanged
	}
	m.mu.RLock()
	cfg := m.currentConfig()
	policy := m.routingPolicy.Load()
	routes := m.modelResolver()
	m.mu.RUnlock()
	ctx = context.WithValue(ctx, routingRequestPolicyKey{}, policy)
	p := &previewScope{RoutingPreview: &RoutingPreview{AsOf: now.UTC(), Strategy: strategyLabel(policy.strategy),
		Priorities: []*RoutingLayer{}, Keys: []RoutingKeyOption{}}, manager: m, routes: routes, cfg: cfg, policy: policy, ctx: ctx, query: q, layers: map[int]*RoutingLayer{}, groups: map[string]struct{}{}}
	if err := p.loadConditions(); err != nil {
		return nil, err
	}
	p.availability = m.models.RoutingAvailability()
	p.Model = p.query.Model
	p.Models = m.models.RoutingModelIDs(q.Provider, 512)
	p.ClientTier = cfg.Codex.AllowClientServiceTier
	if p.query.Model != "" {
		p.images = map[string]bool{}
		for _, id := range CodexImageCatalogIDs(cfg) {
			p.images[strings.ToLower(id)] = true
		}
		for i, rule := range cfg.AuthModelExclusions {
			only, blocked, allowed := ParseAuthModelExclusionModels(rule.Models)
			p.rules = append(p.rules, previewExclusion{rule: rule, index: i + 1, only: only, blocked: blocked, allowed: allowed})
		}
	}
	draft, err := ValidateRoutingChanges(q.Draft)
	if err != nil {
		return nil, err
	}
	var baseline *previewScope
	if q.Compare {
		if len(draft) == 0 {
			return nil, ErrRoutingDraft
		}
		baseline = p.comparisonBaseline()
	}
	for _, rule := range cfg.Routing.PriorityOverrides {
		p.layer(rule.Priority).Override = true
		if baseline != nil {
			baseline.layer(rule.Priority).Override = true
		}
	}
	if err = p.loadRows(draft, baseline); err != nil {
		return nil, err
	}
	if baseline != nil {
		if err = baseline.finish(false); err != nil {
			return nil, err
		}
		for _, layer := range baseline.Priorities {
			layer.Rows = nil
		}
		p.Before = baseline.RoutingPreview
	}
	if err = p.finish(true); err != nil {
		return nil, err
	}
	if m.modelRoutes.Load() != routes.snapshot || m.routingPolicy.Load() != policy || m.routingPublications.Load() != 0 || epoch != m.routingEpoch.Load() {
		return nil, ErrRoutingChanged
	}
	return p.RoutingPreview, ctx.Err()
}

// Comparison shares the input catalog, key admission, binding counts,
// model gates and queue observations. Only edited rows need a second evaluation.
func (p *previewScope) comparisonBaseline() *previewScope {
	p.sharedQueues = make(map[int]int)
	p.pools = make(map[previewPoolKey][]string)
	snapshot := *p.RoutingPreview
	snapshot.Keys = []RoutingKeyOption{}
	snapshot.Models = []string{}
	snapshot.Providers = []string{}
	snapshot.Priorities = []*RoutingLayer{}
	base := *p
	base.RoutingPreview = &snapshot
	base.layers = make(map[int]*RoutingLayer)
	base.groups = make(map[string]struct{})
	return &base
}

func ValidateRoutingChanges(changes []RoutingChange) (map[string]RoutingChange, error) {
	if len(changes) > 200 {
		return nil, ErrRoutingDraft
	}
	result := make(map[string]RoutingChange, len(changes))
	for _, v := range changes {
		if v.Index == "" || len(v.Index) > 256 || v.Revision == "" || len(v.Revision) > 128 || v.Priority == nil && v.Weight == nil ||
			v.Priority != nil && (*v.Priority < -2147483648 || *v.Priority > 2147483647) ||
			v.Weight != nil && (*v.Weight < 0 || *v.Weight > 1000000) {
			return nil, ErrRoutingDraft
		}
		if _, exists := result[v.Index]; exists {
			return nil, ErrRoutingDraft
		}
		result[v.Index] = v
	}
	return result, nil
}

func applyRoutingDraft(a *Auth, change RoutingChange) *Auth {
	next := *a
	next.Attributes = maps.Clone(a.Attributes)
	if next.Attributes == nil {
		next.Attributes = make(map[string]string, 2)
	}
	if change.Priority != nil {
		next.Attributes["priority"] = strconv.Itoa(*change.Priority)
		next.Metadata = maps.Clone(a.Metadata)
		if next.Metadata == nil {
			next.Metadata = make(map[string]any, 1)
		}
		next.Metadata["priority"] = *change.Priority
	}
	if change.Weight != nil {
		next.Attributes[AttributeWeight] = strconv.Itoa(*change.Weight)
	}
	return &next
}

func (p *previewScope) loadConditions() error {
	q := p.query
	if s, ok := p.policy.selector.(*SessionAffinitySelector); ok && s != nil {
		p.selector = s
		p.bindings = s.previewSessionCounts(p.AsOf)
		p.Affinity, p.Strict, p.Across = true, !s.failover, s.acrossPriorities
	}
	if q.Binding != "" {
		index, ok := p.findBinding()
		if !ok {
			return ErrRoutingBinding
		}
		p.BoundIndex = index
	}
	labels := make(map[string]string, len(p.cfg.APIKeyGroups))
	for i := range p.cfg.APIKeyGroups {
		group := &p.cfg.APIKeyGroups[i]
		id := admission.KeyID(strings.TrimSpace(group.APIKey))
		labels[id] = group.Name
		if q.KeyID == id {
			p.key = group
			p.KeyQueue = group.Queue.Enabled
		}
	}
	matched := false
	for _, key := range p.cfg.APIKeys {
		id := admission.KeyID(strings.TrimSpace(key))
		p.Keys = append(p.Keys, RoutingKeyOption{ID: id, Name: labels[id]})
		matched = matched || id == q.KeyID
	}
	if q.KeyID != "" {
		if !matched {
			return ErrRoutingKey
		}
		if c := p.manager.admission; c != nil {
			if data := c.KeySnapshots([]string{q.KeyID}, p.AsOf); len(data) > 0 {
				p.Key = &data[0]
				v := p.Key
				switch {
				case v.RPMLimit > 0 && v.WindowUsed >= v.RPMLimit:
					p.KeyBlock = "key_rpm"
				case v.Limit > 0 && v.Active >= v.Limit:
					p.KeyBlock = "key_concurrency"
				case v.Queued > 0:
					p.KeyBlock = "key_queue"
				}
			}
		}
	}
	if p.key != nil {
		policy := clientKeyPriorityPolicy{allowed: p.key.AllowedPriorities, excluded: p.key.ExcludedPriorities}
		p.ctx = context.WithValue(p.ctx, clientKeyPrioritySnapshotKey{}, &clientKeyPrioritySnapshot{owner: p.policy.owner, policy: policy})
	}
	return nil
}

func (p *previewScope) providerAllowed(provider string) bool {
	return p.key == nil || len(p.key.Providers) == 0 || slices.ContainsFunc(p.key.Providers, func(name string) bool { return strings.EqualFold(strings.TrimSpace(name), provider) })
}
