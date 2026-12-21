package auth

import (
	"context"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

// schedulerAttempt borrows one request under the scheduler read lock. Keep
// routing choices from the original request, but always consult current model
// availability and capacity when admitting a candidate.
type schedulerAttempt struct {
	scheduler      *authScheduler
	routing        *routingRequestPolicy
	ctx            context.Context
	modelKey       string
	pinned         string
	number         int
	format         translator.Format
	slot           *core.AuthRequestSlot
	tried          map[string]struct{}
	allow          func(*Auth) bool
	checkBusyFirst bool
}

func (s *authScheduler) attemptLocked(ctx context.Context, modelKey string, opts core.Options, tried map[string]struct{}, allowed []func(*Auth) bool) schedulerAttempt {
	policy := routingPolicyFromContext(ctx)
	if policy != nil && (policy.manager == nil || policy.manager.scheduler != s) {
		policy = nil
	}
	a := schedulerAttempt{
		scheduler: s, routing: policy, ctx: ctx, modelKey: modelKey,
		pinned: pinnedAuthIDFromMetadata(opts.Metadata), number: selectionAttemptFromMetadata(opts.Metadata),
		format: opts.SourceFormat, slot: opts.AuthRequestSlot, tried: tried,
	}
	if len(allowed) > 0 {
		a.allow = allowed[0]
	}
	return a
}

func (a *schedulerAttempt) strategy(priority int) schedulerStrategy {
	if a.routing != nil {
		return a.routing.strategyForPriority(priority)
	}
	return a.scheduler.strategyForPriorityLocked(priority)
}

type tierSelection struct {
	strategy schedulerStrategy
	width    int
	rpm      int
}

func (t tierSelection) grouped() bool {
	return t.width > 1 || t.rpm > 0
}

func (a *schedulerAttempt) tier(priority int) tierSelection {
	t := tierSelection{strategy: a.strategy(priority)}
	if t.strategy != schedulerStrategyFillFirst {
		return t
	}
	if a.routing != nil {
		t.width = a.routing.rangeForPriority(priority)
		t.rpm = a.routing.rpmForPriority(priority)
	} else {
		t.width = a.scheduler.fillFirstRangeForPriorityLocked(priority)
		t.rpm = a.scheduler.fillFirstPerAuthRPMForPriorityLocked(priority)
	}
	return t
}

// Tier membership survives retries. Only selection excludes tried credentials.
// Grouped fill also needs stable ordinals, independent of capacity and retries.
func (a *schedulerAttempt) member(entry *scheduledAuth) bool {
	if entry == nil || entry.auth == nil {
		return false
	}
	auth := entry.auth
	if a.pinned != "" && auth.ID != a.pinned {
		return false
	}
	models := a.scheduler.models
	return clientKeyPriorityAllowed(a.ctx, auth) &&
		credentialSupportsModelFormat(models, auth, a.format, a.modelKey) &&
		models.ClientModelAvailable(auth.ID, a.modelKey) &&
		(a.strategy(authPriority(auth)) != schedulerStrategyWeightedRoundRobin || authWeight(auth) > 0)
}

func (a *schedulerAttempt) allowed(entry *scheduledAuth) bool {
	if !a.member(entry) {
		return false
	}
	if _, tried := a.tried[entry.auth.ID]; tried {
		return false
	}
	return a.allow == nil || a.allow(entry.auth)
}

func (a *schedulerAttempt) requestPolicy(auth *Auth) authRequestLimitPolicy {
	policy := a.scheduler.requestLimitPolicyForAuthLocked(auth)
	policy.checkBusyFirst = a.checkBusyFirst
	policy.requestSlot = a.slot
	return policy
}

// Keep request-local functions out of the longer-lived provider shards and
// mixed-provider cursors. None of these functions may escape a selection.
type candidateRules struct {
	member      func(*scheduledAuth) bool
	allowed     func(*scheduledAuth) bool
	groupMember func(*scheduledAuth) bool
	policy      func(*Auth) authRequestLimitPolicy
}

func (a *schedulerAttempt) candidates() candidateRules {
	return candidateRules{member: a.member, allowed: a.allowed, policy: a.requestPolicy}
}

// Limiters outlive any single attempt. Keeping them separate from method
// values above also lets the compiler keep candidate rules on the stack.
type selectionLimiters struct {
	requests *authRequestWindowLimiter
	rpm      *fillFirstMinuteLimiter
}

func (s *authScheduler) limiters() selectionLimiters {
	if s == nil {
		return selectionLimiters{}
	}
	return selectionLimiters{requests: s.requestLimiter, rpm: s.fillFirstLimiter}
}
