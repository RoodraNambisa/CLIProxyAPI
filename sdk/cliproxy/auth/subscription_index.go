package auth

import (
	"slices"
	"strings"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// subscriptionIndex is immutable after publication. The original rule positions
// also identify the two independent sources shown in management diagnostics.
type subscriptionIndex struct {
	rules        []internalconfig.RoutingSubscriptionOverride
	byCredential map[string]*subscriptionCandidate
	byPlan       subscriptionBuckets
	byProvider   subscriptionBuckets
	customPlans  map[string]string
}

// Generic rules index each dimension separately. For example, a shared plan
// across many distinct providers does not require scanning every provider.
type subscriptionBuckets map[string]subscriptionBucket

// Store one-based positions so a missing key or wildcard has the zero value.
type subscriptionBucket struct {
	wildcard int   // First rule unrestricted on the other dimension.
	paired   []int // Rules requiring both provider and plan, in order.
}

func (b *subscriptionBuckets) add(values []string, normalize func(string) string, position int, paired bool) {
	if len(values) == 0 {
		return
	}
	if *b == nil {
		*b = make(subscriptionBuckets, len(values))
	}
	for _, value := range values {
		key := normalize(value)
		bucket := (*b)[key]
		if paired {
			bucket.paired = append(bucket.paired, position)
		} else if bucket.wildcard == 0 {
			bucket.wildcard = position
		}
		(*b)[key] = bucket
	}
}

func firstGenericSubscription(provider, plan subscriptionBucket) int {
	best := provider.wildcard
	if plan.wildcard != 0 && (best == 0 || plan.wildcard < best) {
		best = plan.wildcard
	}
	// A paired rule must occur in both lists at the same position.
	short, long := provider.paired, plan.paired
	if len(short) > len(long) {
		short, long = long, short
	}
	for _, position := range short {
		if best != 0 && position >= best {
			break
		}
		i, found := slices.BinarySearch(long, position)
		if found {
			best = position
			break
		}
		long = long[i:]
		if len(long) == 0 {
			break
		}
	}
	return best - 1
}

// All distinct identifiers of one rule share a candidate. Only identifiers
// that occur in multiple rules need a chain, in original configuration order.
type subscriptionCandidate struct {
	position  int
	providers map[string]struct{}
	plans     map[string]struct{}
	next      *subscriptionCandidate
}

func addSubscriptionCandidate(bucket map[string]*subscriptionCandidate, key string, candidate *subscriptionCandidate) {
	if head := bucket[key]; head != nil {
		if head.position == candidate.position {
			return
		}
		link := *candidate
		link.next = head
		candidate = &link
	}
	bucket[key] = candidate
}

func subscriptionProvider(value string) string {
	return strings.ToLower(strings.TrimSpace(value))
}

// Precompute common spellings with the config normalizer. Its alias
// replacement allocates on every call. Never cache runtime metadata.
var commonSubscriptionPlans = func() map[string]string {
	plans := make(map[string]string)
	for _, name := range []string{
		"free", "go", "plus", "pro", "team", "business", "enterprise", "edu",
		"ChatGPTFreePlan", "ChatGPTPlusPlan", "ChatGPTProPlan", "ChatGPTTeamPlan",
		"ChatGPTBusinessPlan", "ChatGPTEnterprisePlan", "self_serve_business", "self_serve_business_usage_based",
	} {
		plans[name] = internalconfig.NormalizeRoutingPlanType(name)
		plans[strings.ToLower(name)] = plans[name]
	}
	return plans
}()

func (idx *subscriptionIndex) lookupPlan(value string) (string, bool) {
	if normalized, ok := commonSubscriptionPlans[value]; ok {
		return normalized, true
	}
	normalized, ok := idx.customPlans[value]
	return normalized, ok
}

// Only the compiler populates custom names. Unrecognized credential values
// still use the config normalizer and cannot grow the published index.
func (idx *subscriptionIndex) compilePlan(value string) string {
	value = strings.TrimSpace(value)
	if normalized, ok := idx.lookupPlan(value); ok {
		return normalized
	}
	normalized := internalconfig.NormalizeRoutingPlanType(value)
	if idx.customPlans == nil {
		idx.customPlans = make(map[string]string)
	}
	idx.customPlans[value] = normalized
	idx.customPlans[strings.ToLower(value)] = normalized
	return normalized
}

func (idx *subscriptionIndex) normalizePlan(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if normalized, ok := idx.lookupPlan(value); ok {
		return normalized
	}
	value = strings.ToLower(value)
	if normalized, ok := idx.lookupPlan(value); ok {
		return normalized
	}
	return internalconfig.NormalizeRoutingPlanType(value)
}

func subscriptionScope(values []string, normalize func(string) string) map[string]struct{} {
	if len(values) == 0 {
		return nil
	}
	scope := make(map[string]struct{}, len(values))
	for _, value := range values {
		scope[normalize(value)] = struct{}{}
	}
	return scope
}

// withRules may share immutable target lists and lookup tables when only
// limits changed. The new policy still gets a separate generation and values.
func (previous *subscriptionIndex) withRules(rules []internalconfig.RoutingSubscriptionOverride) *subscriptionIndex {
	sameTargets, sameLimits := previous.compareRules(rules)
	if sameTargets && sameLimits {
		return previous
	}
	idx := &subscriptionIndex{}
	if sameTargets {
		*idx = *previous
	}
	cloneLimit := func(p *int) *int {
		if p == nil {
			return nil
		}
		return new(*p)
	}
	idx.rules = make([]internalconfig.RoutingSubscriptionOverride, len(rules))
	for i, rule := range rules {
		if sameTargets {
			idx.rules[i] = previous.rules[i]
		} else {
			idx.rules[i] = rule
			idx.rules[i].Providers = slices.Clone(rule.Providers)
			idx.rules[i].PlanTypes = slices.Clone(rule.PlanTypes)
			idx.rules[i].Credentials = slices.Clone(rule.Credentials)
		}
		idx.rules[i].PerAuthConcurrency = cloneLimit(rule.PerAuthConcurrency)
		idx.rules[i].PerAuthRequestLimit = cloneLimit(rule.PerAuthRequestLimit)
		idx.rules[i].PerAuthRequestWindowMinutes = cloneLimit(rule.PerAuthRequestWindowMinutes)
	}
	if !sameTargets {
		idx.compileTargets()
	}
	return idx
}

func (idx *subscriptionIndex) compileTargets() {
	credentials := 0
	for i := range idx.rules {
		rule := &idx.rules[i]
		if len(rule.Credentials) > 0 {
			credentials += len(rule.Credentials)
			continue
		}
		idx.byProvider.add(rule.Providers, subscriptionProvider, i+1, len(rule.PlanTypes) > 0)
		idx.byPlan.add(rule.PlanTypes, idx.compilePlan, i+1, len(rule.Providers) > 0)
	}
	if credentials == 0 {
		return
	}
	idx.byCredential = make(map[string]*subscriptionCandidate, credentials)
	// Prepend in reverse order. Keep scopes separate to avoid multiplying
	// credentials by providers and plans when a rule lists all three.
	for i := len(idx.rules) - 1; i >= 0; i-- {
		rule := &idx.rules[i]
		if len(rule.Credentials) == 0 {
			continue
		}
		candidate := &subscriptionCandidate{
			position:  i,
			providers: subscriptionScope(rule.Providers, subscriptionProvider),
			plans:     subscriptionScope(rule.PlanTypes, idx.compilePlan),
		}
		for _, value := range rule.Credentials {
			if key := strings.TrimSpace(value); key != "" {
				addSubscriptionCandidate(idx.byCredential, key, candidate)
			}
		}
	}
}

func (idx *subscriptionIndex) match(auth *Auth) [2]int {
	matches := [2]int{-1, -1}
	if idx == nil || auth == nil {
		return matches
	}

	// Resolve metadata at most once, and never for a credential-only miss.
	var provider, plan string
	haveProvider, havePlan := idx.byProvider != nil, idx.byPlan != nil
	if haveProvider {
		provider = subscriptionProvider(auth.Provider)
	}
	if havePlan {
		plan = routingAuthPlanUsing(auth, idx.normalizePlan)
	}
	if haveProvider || havePlan {
		matches[0] = firstGenericSubscription(idx.byProvider[provider], idx.byPlan[plan])
	}
	if idx.byCredential == nil {
		return matches
	}

	// ID, Index and FileName have equal precedence. A later lookup can
	// still find an earlier rule in the credential layer.
	for i, key := range [...]string{auth.ID, auth.Index, auth.FileName} {
		if key == "" || i > 0 && key == auth.ID || i == 2 && key == auth.Index {
			continue
		}
		for candidate := idx.byCredential[key]; candidate != nil; candidate = candidate.next {
			if matches[1] >= 0 && candidate.position >= matches[1] {
				break
			}
			if candidate.providers != nil {
				if !haveProvider {
					provider, haveProvider = subscriptionProvider(auth.Provider), true
				}
				if _, ok := candidate.providers[provider]; !ok {
					continue
				}
			}
			if candidate.plans != nil {
				if !havePlan {
					plan, havePlan = routingAuthPlanUsing(auth, idx.normalizePlan), true
				}
				if _, ok := candidate.plans[plan]; !ok {
					continue
				}
			}
			matches[1] = candidate.position
			break
		}
		if matches[1] == 0 {
			break
		}
	}
	return matches
}

// Compare original values, including target order and omitted versus zero limits.
func (idx *subscriptionIndex) compareRules(rules []internalconfig.RoutingSubscriptionOverride) (sameTargets, sameLimits bool) {
	if idx == nil || len(idx.rules) != len(rules) {
		return false, false
	}
	equal := func(a, b *int) bool {
		return a == b || a != nil && b != nil && *a == *b
	}
	sameLimits = true
	for i := range rules {
		a, b := &idx.rules[i], &rules[i]
		if !slices.Equal(a.Providers, b.Providers) || !slices.Equal(a.PlanTypes, b.PlanTypes) || !slices.Equal(a.Credentials, b.Credentials) {
			return false, false
		}
		if !equal(a.PerAuthConcurrency, b.PerAuthConcurrency) || !equal(a.PerAuthRequestLimit, b.PerAuthRequestLimit) ||
			!equal(a.PerAuthRequestWindowMinutes, b.PerAuthRequestWindowMinutes) {
			sameLimits = false
		}
	}
	return true, sameLimits
}

// The scheduler builds next against previous outside its write lock. If another
// publisher won the race, compare its changed priorities by value before deciding
// whether to advance the limiter generation.
func equalSubscriptionIndexes(current, next, previous map[int]*subscriptionIndex) bool {
	if len(current) != len(next) {
		return false
	}
	for priority, index := range next {
		old := current[priority]
		if old == index {
			continue
		}
		if old == previous[priority] {
			return false
		}
		if targets, limits := old.compareRules(index.rules); !targets || !limits {
			return false
		}
	}
	return true
}
