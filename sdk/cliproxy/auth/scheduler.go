package auth

import (
	"strings"
	"sync"
	"time"
)

// schedulerStrategy identifies which built-in routing semantics the scheduler should apply.
type schedulerStrategy int

const (
	schedulerStrategyCustom schedulerStrategy = iota
	schedulerStrategyRoundRobin
	schedulerStrategyFillFirst
	schedulerStrategyRandom
	schedulerStrategyWeightedRoundRobin
)

// scheduledState describes how an auth currently participates in a model shard.
type scheduledState int

const (
	scheduledStateReady scheduledState = iota
	scheduledStateCooldown
	scheduledStateBlocked
	scheduledStateDisabled
)

// authScheduler keeps the incremental provider/model scheduling state used by Manager.
type authScheduler struct {
	owner                     *policyOwner
	models                    schedulingModels
	globalConcurrency         int
	priorityConcurrency       map[int]int
	mu                        sync.RWMutex
	strategy                  schedulerStrategy
	globalFillFirstRange      int
	globalFillFirstPerAuthRPM int
	globalPerAuthRequestLimit int
	globalRequestWindow       int
	priorityRules             map[int]schedulerStrategy
	priorityFillFirstRanges   map[int]int
	priorityFillFirstRPMs     map[int]int
	priorityRequestLimits     map[int]int
	priorityRequestWindows    map[int]int
	prioritySubscriptionRules map[int]*subscriptionIndex
	requestLimitGeneration    uint64
	providers                 map[string]*providerScheduler
	authProviders             map[string]string
	remappedProviders         map[string]int
	blockedAuths              map[string]struct{}
	// requestRefreshBlocks keeps credentials out of routing while a request-triggered
	// credential refresh is in flight, independently of configured cooldown policy.
	requestRefreshBlocks map[string]int
	fillFirstLimiter     *fillFirstMinuteLimiter
	requestLimiter       *authRequestWindowLimiter
	mixedCursorMu        sync.Mutex
	mixedCursors         map[string]int
	mixedWeightedStates  map[string]*smoothWeightedState
}

// providerScheduler stores auth metadata and model shards for a single provider.
type providerScheduler struct {
	membership  modelMembership
	mu          sync.Mutex
	providerKey string
	auths       map[string]*scheduledAuthMeta
	modelShards map[string]*modelScheduler
}

// scheduledAuthMeta stores the immutable scheduling fields derived from an auth snapshot.
type scheduledAuthMeta struct {
	auth                 *Auth
	providerKey          string
	priority             int
	websocketEnabled     bool
	supportedModelSet    map[string]struct{}
	accessTokenExpiresAt time.Time
	hasAccessTokenExpiry bool
	uploadCooldownUntil  time.Time
}

// modelScheduler tracks ready and blocked auths for one provider/model combination.
type modelScheduler struct {
	fillMembers             map[int][]*scheduledAuth
	fillMembersWS           map[int][]*scheduledAuth
	modelKey                string
	sessionCatalogVersion   uint64
	requiresUpload          bool
	uploadBlockedByPriority map[int][]*scheduledAuth
	entries                 map[string]*scheduledAuth
	priorityOrder           []int
	readyByPriority         map[int]*readyBucket
	blocked                 cooldownQueue
	expiring                tokenExpiryQueue
}

// scheduledAuth stores the runtime scheduling state for a single auth inside a model shard.
type scheduledAuth struct {
	meta        *scheduledAuthMeta
	auth        *Auth
	state       scheduledState
	nextRetryAt time.Time
	expiryIndex int
}

// readyBucket keeps the ready views for one priority level.
type readyBucket struct {
	fill   readyView
	fillWS readyView
	all    readyView
	ws     readyView
}

// readyView holds the selection order for selection traversal.
type readyView struct {
	fillRPM      *fillRPMIndex
	flat         []*scheduledAuth
	lastPicked   string
	lastPosition int
	weighted     smoothWeightedState
	limited      *requestLimitReadyIndex
}

// cooldownQueue is the blocked auth collection ordered by next retry time during rebuilds.
type cooldownQueue []*scheduledAuth

type readyViewCursorState struct {
	lastPicked string
	weighted   smoothWeightedState
}

type readyBucketCursorState struct {
	all readyViewCursorState
	ws  readyViewCursorState
}

func snapshotReadyViewCursors(view readyView) readyViewCursorState {
	return readyViewCursorState{lastPicked: view.lastPicked, weighted: view.weighted.clone()}
}

func restoreReadyViewCursors(view *readyView, state readyViewCursorState) {
	if view == nil {
		return
	}
	view.lastPicked = state.lastPicked
	view.weighted = state.weighted.clone()
}

// newAuthScheduler constructs an empty scheduler configured for the supplied selector strategy.
func newAuthScheduler(models schedulingModels, selector Selector) *authScheduler {
	return &authScheduler{
		models:                    models,
		strategy:                  selectorStrategy(selector),
		globalFillFirstRange:      fillFirstRangeFromSelector(selector),
		globalFillFirstPerAuthRPM: 0,
		priorityRules:             make(map[int]schedulerStrategy),
		priorityFillFirstRanges:   make(map[int]int),
		priorityFillFirstRPMs:     make(map[int]int),
		priorityRequestLimits:     make(map[int]int),
		priorityRequestWindows:    make(map[int]int),
		requestLimitGeneration:    1,
		providers:                 make(map[string]*providerScheduler),
		authProviders:             make(map[string]string),
		blockedAuths:              make(map[string]struct{}),
		requestRefreshBlocks:      make(map[string]int),
		fillFirstLimiter:          newFillFirstMinuteLimiter(),
		requestLimiter:            newAuthRequestWindowLimiter(),
		mixedCursors:              make(map[string]int),
	}
}

// setSelector updates the active built-in strategy and resets mixed-provider cursors.
func (s *authScheduler) setSelector(selector Selector) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.strategy = selectorStrategy(selector)
	s.globalFillFirstRange = fillFirstRangeFromSelector(selector)
	s.mu.Unlock()
	s.mixedCursorMu.Lock()
	defer s.mixedCursorMu.Unlock()
	clear(s.mixedCursors)
	clear(s.mixedWeightedStates)
}

// rebuild recreates the complete scheduler state from an auth snapshot.
func (s *authScheduler) rebuild(auths []*Auth) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.providers = make(map[string]*providerScheduler)
	s.authProviders = make(map[string]string)
	s.remappedProviders = nil
	s.mixedCursorMu.Lock()
	s.mixedCursors = make(map[string]int)
	s.mixedWeightedStates = make(map[string]*smoothWeightedState)
	s.mixedCursorMu.Unlock()
	now := time.Now()
	for _, auth := range auths {
		s.upsertAuthLocked(auth, now, true)
	}
}

// upsertAuth incrementally synchronizes one auth into the scheduler.
func (s *authScheduler) upsertAuth(auth *Auth) {
	s.upsertAuthWithModelRefresh(auth, true)
}

// upsertAuthState incrementally synchronizes auth runtime state without
// rebuilding the registered supported model set from the scheduler registry.
func (s *authScheduler) upsertAuthState(auth *Auth) {
	s.upsertAuthWithModelRefresh(auth, false)
}

func (s *authScheduler) upsertAuthWithModelRefresh(auth *Auth, refreshSupportedModels bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.upsertAuthLocked(auth, time.Now(), refreshSupportedModels)
}

// removeAuth deletes one auth from every scheduler shard that references it.
func (s *authScheduler) removeAuth(authID string) {
	if s == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeAuthLocked(authID)
	if s.requestLimiter != nil {
		s.requestLimiter.remove(authID)
	}
}

func (s *authScheduler) blockAuth(authID string) {
	if s == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.mu.Lock()
	if s.blockedAuths == nil {
		s.blockedAuths = make(map[string]struct{})
	}
	s.blockedAuths[authID] = struct{}{}
	s.removeAuthLocked(authID)
	s.mu.Unlock()
}

func (s *authScheduler) unblockAuth(authID string, auth *Auth) {
	if s == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.mu.Lock()
	delete(s.blockedAuths, authID)
	if auth != nil {
		s.upsertAuthLocked(auth, time.Now(), true)
	}
	s.mu.Unlock()
}

func (s *authScheduler) blockAuthRequestRefresh(authID string) {
	if s == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.mu.Lock()
	if s.requestRefreshBlocks == nil {
		s.requestRefreshBlocks = make(map[string]int)
	}
	s.requestRefreshBlocks[authID]++
	s.removeAuthLocked(authID)
	s.mu.Unlock()
}

func (s *authScheduler) unblockAuthRequestRefresh(authID string, auth *Auth) {
	if s == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.mu.Lock()
	blocks := s.requestRefreshBlocks[authID]
	if blocks <= 0 {
		s.mu.Unlock()
		return
	}
	remaining := blocks - 1
	if remaining > 0 {
		s.requestRefreshBlocks[authID] = remaining
		s.mu.Unlock()
		return
	}
	delete(s.requestRefreshBlocks, authID)
	if auth != nil {
		s.upsertAuthLocked(auth, time.Now(), true)
	}
	s.mu.Unlock()
}
