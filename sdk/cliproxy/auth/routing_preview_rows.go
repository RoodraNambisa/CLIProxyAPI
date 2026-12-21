package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

// RoutingRevision binds a change to one record and its routing fields. Unrelated
// traffic, cooldown and token renewals must not invalidate an administrator's work.
func RoutingRevision(a *Auth) string {
	if a == nil {
		return ""
	}
	if id := a.Attributes["config_id"]; id != "" {
		return a.Attributes["config_revision"]
	}
	if a.FileName == "" && a.Attributes["path"] == "" || a.Attributes["runtime_only"] == "true" || ChatGPTWebAuthRetainedForDependents(a) || IsRetiredGeminiCLIAuth(a) {
		return ""
	}
	// The file editor operates on top-level credential names only. Linked
	// subdirectories may be loaded for inference but are not writable here.
	if name := strings.TrimSpace(a.FileName); name != "" && !filepath.IsAbs(name) && filepath.Base(name) != name {
		return ""
	}
	// A fill-order record may survive a same-name replacement. A renewal family
	// is preserved only across a verified refresh of the same live record.
	identity := a.requestRefreshFamilyID
	if identity == "" {
		identity = a.RuntimeInstanceID()
	}
	if identity == "" {
		identity = a.Attributes[SourceHashAttributeKey]
	}
	var scratch [320]byte
	signature := scratch[:0]
	for _, value := range []string{a.ID, a.Provider, identity} {
		signature = strconv.AppendInt(signature, int64(len(value)), 10)
		signature = append(signature, ':')
		signature = append(signature, value...)
	}
	signature = strconv.AppendInt(signature, int64(authPriority(a)), 10)
	signature = append(signature, ':')
	signature = strconv.AppendInt(signature, authWeight(a), 10)
	digest := sha256.Sum256(signature)
	return hex.EncodeToString(digest[:16])
}

// RoutingWeightEditable excludes keyless parent channels. Weight belongs to
// each OpenAI-compatible key, while priority can also be set on a parent.
func RoutingWeightEditable(a *Auth) bool {
	return a != nil && (a.Attributes["config_kind"] != "openai" || a.Attributes["config_parent_id"] != "")
}

// RoutingTarget refuses ambiguous handles instead of silently editing the first match.
func (m *Manager) RoutingTarget(index string) (*Auth, bool) {
	return m.readCredentials().routingTarget(index)
}

func (view credentialReader) routingTarget(index string) (*Auth, bool) {
	view.guard.RLock()
	defer view.guard.RUnlock()
	if a := view.directory.uniqueAuthLocked(index); a != nil {
		return a.Clone(), true
	}
	return nil, false
}

type previewRef struct {
	catalog   *Auth
	ambiguous bool
}

func (d *credentialDirectory) previewRefsLocked() []previewRef {
	refs := make([]previewRef, 0, len(d.indexes.management))
	for _, entry := range d.indexes.management {
		if entry != nil {
			refs = append(refs, previewRef{catalog: entry})
		}
	}
	return refs
}

// The catalog replaces entries rather than mutating them in place. Copy only
// references while holding the manager lock. No live auth or token is cached.
func (view credentialReader) previewRefs() []previewRef {
	view.guard.RLock()
	refs := view.directory.previewRefsLocked()
	view.guard.RUnlock()
	// Bound the read lock while looking up sparse index buckets. This allows a
	// concurrent auth update to progress even on a six-figure inventory.
	for start := 0; start < len(refs); start += 128 {
		view.guard.RLock()
		for i := start; i < min(start+128, len(refs)); i++ {
			refs[i].ambiguous = !view.directory.uniqueOwnerLocked(refs[i].catalog.Index, refs[i].catalog.ID)
		}
		view.guard.RUnlock()
	}
	return refs
}

// Capture one immutable scheduler input. Reordering can replace the auth pointer
// under provider.mu, so copy it there. Work such as model matching runs unlocked.
func (s *authScheduler) previewMeta(id string) (scheduledAuthMeta, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if provider := s.providers[s.authProviders[id]]; provider != nil {
		provider.mu.Lock()
		meta := provider.auths[id]
		if meta != nil {
			copyMeta := *meta
			provider.mu.Unlock()
			return copyMeta, ""
		}
		provider.mu.Unlock()
	}
	if s.requestRefreshBlocks[id] > 0 {
		return scheduledAuthMeta{}, "refreshing"
	}
	return scheduledAuthMeta{}, "unavailable"
}

func (p *previewScope) loadRows(changes map[string]RoutingChange, baseline *previewScope) error {
	refs := p.manager.readCredentials().previewRefs()
	// Use a single row arena and sort light pointers. Growing per-layer struct
	// slices repeatedly copies the entire board on large installations.
	size := len(refs)
	if p.query.Provider != "" {
		size = 0
		for _, ref := range refs {
			if strings.EqualFold(strings.TrimSpace(ref.catalog.Provider), p.query.Provider) {
				size++
			}
		}
	}
	arena := make([]RoutingRow, size)
	providers := make(map[string]struct{})
	for i, ref := range refs {
		if i%256 == 0 {
			if err := p.ctx.Err(); err != nil {
				return err
			}
		}
		summary := ref.catalog
		if IsRetiredGeminiCLIAuth(summary) || ChatGPTWebAuthRetainedForDependents(summary) {
			continue
		}
		provider := strings.ToLower(strings.TrimSpace(summary.Provider))
		if provider == "" {
			continue
		}
		providers[provider] = struct{}{}
		if p.query.Provider != "" && p.query.Provider != provider {
			if change, ok := changes[summary.Index]; ok {
				target, unique := p.manager.RoutingTarget(summary.Index)
				if !unique || RoutingRevision(target) != change.Revision {
					return ErrRoutingChanged
				}
				if change.Weight != nil && !RoutingWeightEditable(target) {
					return ErrRoutingDraft
				}
				delete(changes, summary.Index)
			}
			continue
		}
		meta, missing := p.manager.scheduler.previewMeta(summary.ID)
		var inactiveWeight int64
		var inactiveRevision string
		if meta.auth == nil {
			// Disabled records have no scheduler entry. Retrieve only the immutable
			// scalar view needed for display and conditional writes.
			p.manager.mu.RLock()
			current := p.manager.credentials.get(summary.ID)
			if current != nil {
				inactiveWeight = authWeight(current)
				inactiveRevision = RoutingRevision(current)
				meta.websocketEnabled = authWebsocketsEnabled(current)
			}
			p.manager.mu.RUnlock()
			if current == nil {
				return ErrRoutingChanged
			}
			meta.auth = summary
			if summary.Disabled || summary.Status == StatusDisabled {
				missing = "disabled"
			}
		}
		a := meta.auth
		if a.ID != summary.ID || !strings.EqualFold(a.Provider, summary.Provider) {
			return ErrRoutingChanged
		}
		revision := ""
		weight := authWeight(a)
		if missing != "" {
			weight = inactiveWeight
			revision = inactiveRevision
		} else {
			revision = RoutingRevision(a)
		}
		if ref.ambiguous {
			revision = ""
		}
		canWeight := revision != "" && RoutingWeightEditable(a)
		prior, priorWeight := a, weight
		moved := false
		if change, ok := changes[summary.Index]; ok {
			if change.Weight != nil && !canWeight {
				return ErrRoutingDraft
			}
			moved = change.Priority != nil && *change.Priority != authPriority(a)
			if revision == "" || revision != change.Revision {
				return ErrRoutingChanged
			}
			a = applyRoutingDraft(a, change)
			if change.Weight != nil {
				weight = int64(*change.Weight)
			}
			meta.auth = a
			delete(changes, summary.Index)
		}
		priority := authPriority(a)
		layer := p.layer(priority)
		r := &arena[p.Total]
		*r = RoutingRow{WeightEditable: canWeight, Index: summary.Index, Priority: priority, Weight: weight, Kind: "file", Provider: provider, Revision: revision, Websocket: meta.websocketEnabled, rank: a.FillOrderRank(), sortKey: a.ID}
		if a.fillOrderRecord != nil {
			r.FillPosition = a.fillOrderRecord.Position
		}
		if a.Attributes["config_id"] != "" {
			r.Kind = "api"
			r.Name = strings.TrimSpace(a.Label)
			if r.Name == "" {
				r.Name = a.Attributes["config_parent_name"]
			}
		} else if a.FileName != "" {
			r.Name = filepath.Base(a.FileName)
		}
		if r.Name == "" {
			r.Name = r.Index
		}
		if len(r.Name) > 512 {
			r.Name = strings.ToValidUTF8(r.Name[:509], "") + "…"
		}
		r.Sessions = p.bindings[a.ID]
		if c := p.manager.admission; c != nil {
			stats := c.Traffic.Lookup("credential", a.ID).Snapshot(p.AsOf)
			r.Active, r.RPM = stats.Active, stats.RPM60
		}
		var usage previewUsage
		if baseline != nil && prior != a {
			original := *r
			original.Priority, original.Weight = authPriority(prior), priorWeight
			prevLayer := baseline.layer(original.Priority)
			prevMeta := meta
			prevMeta.auth = prior
			baseline.evaluate(&original, prevLayer, prior, &prevMeta, missing, false, &usage)
			baseline.addRow(prevLayer, &original)
		}
		p.evaluate(r, layer, a, &meta, missing, moved, &usage)
		p.addRow(layer, r)
		if baseline != nil && prior == a {
			baseline.addRow(baseline.layer(priority), r)
		}
	}
	if len(changes) > 0 {
		return ErrRoutingChanged
	}
	p.Providers = make([]string, 0, len(providers))
	for name := range providers {
		p.Providers = append(p.Providers, name)
	}
	slices.Sort(p.Providers)
	return nil
}

type previewUsage struct {
	window      requestWindowSample
	seenWindow  bool
	legacyCount int
	seenLegacy  bool
}

func (p *previewScope) addRow(layer *RoutingLayer, r *RoutingRow) {
	if r.TierSource != "" {
		layer.TierApplicable++
	}
	if r.providerMember {
		p.groups[r.Provider] = struct{}{}
	}
	defaultLimit, minutes := layer.RequestLimit, layer.WindowMinutes
	if defaultLimit == 0 && layer.FillRPM > 0 {
		defaultLimit, minutes = layer.FillRPM, 1
	}
	if r.Concurrency != layer.Concurrency || r.Limit != defaultLimit || r.Limit > 0 && r.Minutes != minutes {
		layer.LimitOverrides++
	}
	layer.Sessions += r.Sessions
	layer.RPM += r.RPM
	if r.Concurrency > 0 {
		layer.Slots += int64(r.Concurrency)
	} else {
		layer.Unlimited++
	}
	if r.Limit > 0 {
		layer.Remaining += int64(max(0, r.Limit-r.Used))
	} else {
		layer.UnlimitedRequests++
	}
	layer.Total++
	p.Total++
	layer.Active += r.Active
	if r.Reason == "" {
		// Show effective policies for eligible credentials, including model
		// and channel overrides hidden behind the same priority.
		if r.TierSource != "" {
			if layer.TierCounts == nil {
				layer.TierCounts = make(map[string]int, 2)
			}
			tier := r.Tier
			if r.TierSource == "pool" {
				tier = "pool"
			} else if tier == "" {
				tier = "payload"
			}
			layer.TierCounts[tier]++
			if r.TierSource != "global" && r.TierSource != "priority" && r.TierSource != "payload" {
				layer.TierExceptions++
			}
		}
		layer.Available++
		p.Available++
	} else {
		layer.Reasons[r.Reason]++
		if r.RetryAt > p.AsOf.UnixMilli() && (layer.Earliest == 0 || r.RetryAt < layer.Earliest) {
			layer.Earliest = r.RetryAt
		}

	}
	layer.Rows = append(layer.Rows, r)
}

func (p *previewScope) evaluate(r *RoutingRow, l *RoutingLayer, a *Auth, meta *scheduledAuthMeta, missing string, moved bool, usage *previewUsage) {
	model := p.query.Model
	selected := model
	if model != "" {
		selected = p.manager.selectionModelKeyForAuth(a, model)
	}
	if isCodexProvider(a, "") || a.Attributes["config_kind"] == "openai" || a.Attributes["compat_name"] != "" || a.Provider == "openai-compatibility" {
		upstream := selected
		if alias := p.manager.lookupAPIKeyUpstreamModel(a.ID, selected); alias != "" {
			upstream = canonicalModelKey(alias)
		}
		r.Tier, r.TierSource = ResolveServiceTierPolicy(p.ctx, p.cfg, a, upstream)
		if r.TierSource == "" {
			r.TierSource = "payload"
		}
	}
	summary, policy := p.manager.authRequestLimits(a)
	r.RequestSource, r.ConcurrencySource = summary.Source, summary.ConcurrencySource
	r.Concurrency, r.Limit, r.Minutes = policy.concurrency, policy.limit, policy.windowMinutes
	var reset time.Time
	if r.Limit > 0 {
		if !usage.seenWindow {
			usage.window = p.manager.authRequestLimiter().sample(a.ID)
			usage.seenWindow = true
		}
		use := usage.window.usageAt(policy, p.AsOf)
		r.Used = use.limit - use.remaining
		reset = use.resetAt
	} else if l.FillRPM > 0 {
		r.Limit, r.Minutes, r.legacyRPM = l.FillRPM, 1, true
		if !usage.seenLegacy {
			limiter := p.manager.fillFirstLimiter()
			limiter.mu.Lock()
			if limiter.window == fillFirstMinuteWindow(p.AsOf) {
				usage.legacyCount = limiter.counts[a.ID]
			}
			limiter.mu.Unlock()
			usage.seenLegacy = true
		}
		r.Used = usage.legacyCount
		reset = p.AsOf.Truncate(time.Minute).Add(time.Minute)
	}
	// The request provider set is computed before client priority, State,
	// transport and local capacity filtering. Only a provider restriction
	// or a missing model may reduce a mixed route to a single provider.
	if !p.providerAllowed(r.Provider) {
		r.Reason = "provider_scope"
		return
	}
	switch {
	case missing != "":
		r.Reason = missing
	case a.Disabled || a.Status == StatusDisabled:
		r.Reason = "disabled"
	case model == "" || p.acceptsModel(a, meta, r, model, selected, moved):
		r.providerMember = true
	}
	if !clientKeyPriorityAllowed(p.ctx, a) {
		r.Reason, r.Rule = "priority_scope", 0
	}
	if r.Reason != "" {
		return
	}
	if l.Strategy == "weighted-round-robin" && r.Weight <= 0 {
		r.Reason = "weight_zero"
		return
	}
	blocked, reason, next := isAuthBlockedForModelWithExpiry(a, selected, p.AsOf, meta.accessTokenExpiresAt, meta.hasAccessTokenExpiry)
	switch {
	case model != "" && !credentialSupportsModelFormat(p.manager.models, a, translator.FormatOpenAI, model):
		r.Reason = "format"
	case model != "" && !p.availability.Available(a.ID, selected, p.AsOf):
		r.Reason = "state"
	default:
		switch {
		case reason == blockReasonDisabled:
			r.Reason = "disabled"
		case reason == blockReasonCooldown:
			r.Reason = "cooldown"
			if chatGPTWebImageQuotaExhaustedForRoutingDiagnostics(a, selected, p.AsOf) {
				r.Reason = "quota"
			}
		case blocked:
			r.Reason = "unavailable"
		case model != "" && !p.poolAvailable(a, meta, r, model, selected):
			return
		default:
			if r.Limit > 0 && r.Used >= r.Limit {
				r.Reason = "rpm"
				r.RetryAt = reset.UnixMilli()
			} else if r.Concurrency > 0 && r.Active >= r.Concurrency {
				r.Reason = "concurrency"
			}
		}
		if !next.IsZero() {
			r.RetryAt = next.UnixMilli()
		}
	}

	// The fast scheduler forms fixed fill groups before applying request
	// filters. The compatibility selector filters these rows first.
	if l.Strategy == "fill-first" && (r.Reason == "format" || r.Reason == "state") {
		r.filteredMember = !blocked || reason != blockReasonDisabled && !next.IsZero()
	}
}
