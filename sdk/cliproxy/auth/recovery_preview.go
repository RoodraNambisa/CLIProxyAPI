package auth

import (
	"context"
	"encoding/hex"
	"iter"
	"slices"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// Recovery can inspect a provider's presence but cannot call the executor or
// spend quota. A replay must pass the regular admission path independently.
type recoveryPreview struct {
	*previewScope
	providers interface{ has(string) bool }
	sources   []string
}

func (v credentialReader) scheduledCandidateCurrent(a *Auth) bool {
	v.guard.RLock()
	defer v.guard.RUnlock()
	current := v.directory.get(a.ID)
	return current != nil && current.installationID == a.installationID &&
		current.routingMetadataVersion == a.routingMetadataVersion && !v.directory.selectionBlockedLocked(a.ID)
}

func (s *authScheduler) recoverySources(providers []string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, name := range providers {
		if s.remappedProviders[name] == 0 {
			continue
		}
		sources := slices.Clone(providers)
		for source := range s.remappedProviders {
			if !slices.Contains(providers, source) {
				sources = append(sources, source)
			}
		}
		return sources
	}
	return providers
}

// Membership is rechecked after releasing the directory lock. Short-circuit
// on a ready sibling without copying a provider bucket or holding a lock
// across registry calls.
func (v credentialReader) recoveryIDs(sources []string) iter.Seq[string] {
	return func(yield func(string) bool) {
		for _, source := range sources {
			v.guard.RLock()
			for id := range v.directory.providerIDs(source) {
				v.guard.RUnlock()
				if !yield(id) {
					return
				}
				v.guard.RLock()
			}
			v.guard.RUnlock()
		}
	}
}

func (p *recoveryPreview) capacity(a *Auth, failed bool) (bool, time.Time) {
	_, limits := p.scheduler.requestLimits(a)
	if !failed && limits.concurrency > 0 && p.traffic != nil && p.traffic.CredentialSnapshot(a.ID, p.AsOf).Active >= limits.concurrency {
		return false, time.Time{}
	}
	if limits.limit > 0 {
		usage := p.scheduler.previewWindow(a.ID).usageAt(limits, p.AsOf)
		if usage.remaining <= 0 {
			return false, usage.resetAt
		}
	} else if p.policy.strategyForPriority(limits.priority) == schedulerStrategyFillFirst {
		if rpm := p.policy.rpmForPriority(limits.priority); rpm > 0 && p.scheduler.previewMinute(a.ID, p.AsOf) >= rpm {
			return false, p.AsOf.Truncate(time.Minute).Add(time.Minute)
		}
	}
	return true, time.Time{}
}

// A replay opens a new logical request. The current key lease will be
// released, but its RPM charge will still count towards the next admission.
func replayKeyAvailable(traffic previewTraffic, ctx context.Context, now time.Time) bool {
	digest, required := clientKeyScope(ctx)
	if digest == [32]byte{} || traffic == nil {
		return true
	}
	keys := traffic.KeySnapshots([]string{hex.EncodeToString(digest[:16])}, now)
	if len(keys) == 0 {
		return !required
	}
	key := keys[0]
	if logicalFrom(ctx) != nil {
		key.Active--
	}
	return (key.RPMLimit <= 0 || key.WindowUsed < key.RPMLimit) && (key.Limit <= 0 || key.Active < key.Limit) && key.Queued == 0
}

func (p *recoveryPreview) evaluateReplay(providers []string, model string, opts core.Options, failedID string, rounds ...*requestRoundState) (bool, time.Time) {
	ctx, now, policy := p.ctx, p.AsOf, p.policy
	if !replayKeyAvailable(p.traffic, ctx, now) {
		return false, time.Time{}
	}
	var round requestRoundState
	if len(rounds) > 0 && rounds[0] != nil {
		round = *rounds[0]
	}
	maxCredentials := policy.retry.credentials
	// A stream failure may arrive after selection returned. A pinned
	// continuation could only have attempted the owner in that round.
	if len(round.attempted) == 0 && (maxCredentials > 0 || len(policy.priorityMaxRetries) != 0) {
		owner, _ := p.scheduler.previewMeta(failedID)
		if owner.auth == nil {
			return false, time.Time{}
		}
		round.attempted, round.attemptedByPriority = nil, nil
		round.markAttempted(owner.auth)
	}
	allowed := policy.roundPickAllowed(&round, maxCredentials)
	gates := p.models.RoutingAvailability()
	route := canonicalModelKey(model)
	var earliest time.Time
	needsImage := slices.Contains(providers, "chatgpt-web") && (opts.Metadata[core.ImageGenerationResultStateMetadataKey] != nil ||
		requestHasImageGenerationToolForFallback(core.Request{}, opts))
	for id := range p.credentials.recoveryIDs(p.sources) {
		if ctx.Err() != nil {
			return false, time.Time{}
		}
		meta, missing := p.scheduler.previewMeta(id)
		a := meta.auth
		if missing != "" || a == nil || a.RuntimeInstanceRetired() || !clientKeyPriorityAllowed(ctx, a) ||
			!credentialSupportsModelFormat(p.models, a, opts.SourceFormat, model) ||
			(policy.strategyForPriority(meta.priority) == schedulerStrategyWeightedRoundRobin && authWeight(a) <= 0) {
			continue
		}
		provider := a.ExecutionProvider()
		if !slices.Contains(providers, provider) {
			continue
		}
		selected := p.routes.selectionModelKeyForAuth(a, model)
		if !p.providers.has(provider) || !supportsModelKeys(p.models, a.ID, route, selected) || !p.credentials.scheduledCandidateCurrent(a) {
			continue
		}
		blocked, reason, next := isAuthBlockedForModelWithExpiry(a, selected, now, meta.accessTokenExpiresAt, meta.hasAccessTokenExpiry)
		if core.ChatGPTWebUploadRequired(opts) {
			blocked, _, next = withChatGPTWebUploadBlock(blocked, reason, next, meta.uploadCooldownUntil, now)
		}
		if blocked && next.IsZero() {
			continue
		}
		if provider == "chatgpt-web" && needsImage {
			if unavailable, reset := chatGPTWebImageCapabilityUnavailable(a, now); unavailable {
				if !reset.After(now) {
					continue
				}
				if reset.After(next) {
					next = reset
				}
			}
		}
		var row RoutingRow
		if !p.poolAvailable(a, &meta, &row, model, selected) {
			if row.RetryAt == 0 {
				continue
			}
			if retry := time.UnixMilli(row.RetryAt); retry.After(next) {
				next = retry
			}
		}
		capacity, reset := p.capacity(a, id == failedID)
		if reset.After(next) {
			next = reset
		}
		// A closed registry gate prevents replay. Still retain the credential's
		// known cooldown as a retry hint, even while the gate hides the route.
		if next.IsZero() && capacity && id != failedID && gates.Available(id, selected, now) && gates.Available(id, route, now) {
			if _, tried := round.tried[id]; tried || !allowed(a) {
				continue
			}
			return true, time.Time{}
		}
		if next.After(now) && (earliest.IsZero() || next.Before(earliest)) {
			earliest = next
		}
	}

	return false, earliest
}
