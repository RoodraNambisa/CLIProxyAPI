package auth

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	ChatGPTWebDeletionStateRetained = "retained_for_dependents"

	chatGPTWebCredentialUIDKey            = "credential_uid"
	chatGPTWebRefreshStrategyKey          = "refresh_strategy"
	chatGPTWebSourceCredentialUIDKey      = "source_credential_uid"
	chatGPTWebSourceAuthIDKey             = "source_auth_id"
	chatGPTWebSourceProxyURLKey           = "source_proxy_url"
	chatGPTWebDeletionStateKey            = "deletion_state"
	chatGPTWebDeletionRequestedAtKey      = "deletion_requested_at"
	chatGPTWebDeletionPreviousDisabledKey = "deletion_previous_disabled"
	chatGPTWebDependencyReservationsKey   = "chatgpt_web_dependency_reservations"
	chatGPTWebDependencyReservationTTL    = 15 * time.Minute
)

// ChatGPTWebDependencyReservation protects the interval between validating a
// Codex source and persisting its linked Web credential.
type ChatGPTWebDependencyReservation struct {
	ID            string `json:"id,omitempty"`
	AuthID        string `json:"auth_id"`
	CredentialUID string `json:"credential_uid"`
	ExpiresAt     string `json:"expires_at"`
}

// ChatGPTWebDependencyGraph indexes linked Web credentials by their stable
// Codex source credential UID. Duplicate source UIDs are treated as ambiguous.
type ChatGPTWebDependencyGraph struct {
	sourcesByUID    map[string]*Auth
	duplicateUIDs   map[string]struct{}
	dependentsByUID map[string][]*Auth
}

type chatGPTWebDependencyMutationContextKey struct{}

type chatGPTWebDependencyMutationToken struct {
	manager *Manager
	parent  *chatGPTWebDependencyMutationToken
	active  atomic.Bool
	nested  chan struct{}
	once    sync.Once
	release func()
}

type contextMutex struct {
	once      sync.Once
	semaphore chan struct{}
}

func (lock *contextMutex) lock(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	lock.once.Do(func() {
		lock.semaphore = make(chan struct{}, 1)
		lock.semaphore <- struct{}{}
	})
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-lock.semaphore:
	}
	if errContext := ctx.Err(); errContext != nil {
		lock.semaphore <- struct{}{}
		return errContext
	}
	return nil
}

func (lock *contextMutex) unlock() {
	lock.semaphore <- struct{}{}
}

func chatGPTWebDependencyTokenForManager(ctx context.Context, manager *Manager) *chatGPTWebDependencyMutationToken {
	token, _ := ctx.Value(chatGPTWebDependencyMutationContextKey{}).(*chatGPTWebDependencyMutationToken)
	for current := token; current != nil; current = current.parent {
		if current.manager == manager && current.active.Load() {
			return current
		}
	}
	return nil
}

func (token *chatGPTWebDependencyMutationToken) lockNested(ctx context.Context) (func(), bool, error) {
	if token == nil || token.nested == nil {
		return nil, false, nil
	}
	select {
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case <-token.nested:
	}
	if errContext := ctx.Err(); errContext != nil {
		token.nested <- struct{}{}
		return nil, false, errContext
	}
	if !token.active.Load() {
		token.nested <- struct{}{}
		return nil, false, nil
	}
	var once sync.Once
	return func() {
		once.Do(func() { token.nested <- struct{}{} })
	}, true, nil
}

func (token *chatGPTWebDependencyMutationToken) unlock() {
	if token == nil {
		return
	}
	token.once.Do(func() {
		if token.nested != nil {
			<-token.nested
		}
		token.active.Store(false)
		if token.release != nil {
			token.release()
		}
		if token.nested != nil {
			token.nested <- struct{}{}
		}
	})
}

func newChatGPTWebDependencyMutationToken(
	manager *Manager,
	parent *chatGPTWebDependencyMutationToken,
	release func(),
) *chatGPTWebDependencyMutationToken {
	token := &chatGPTWebDependencyMutationToken{
		manager: manager,
		parent:  parent,
		nested:  make(chan struct{}, 1),
		release: release,
	}
	token.nested <- struct{}{}
	token.active.Store(true)
	return token
}

func (m *Manager) lockChatGPTWebDependencyMutationContext(ctx context.Context, authID string, incoming *Auth, force bool) (context.Context, func(), error) {
	if m == nil {
		return ctx, func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if token := chatGPTWebDependencyTokenForManager(ctx, m); token != nil {
		unlockNested, reused, errNested := token.lockNested(ctx)
		if errNested != nil {
			return ctx, nil, errNested
		}
		if reused {
			parent, _ := ctx.Value(chatGPTWebDependencyMutationContextKey{}).(*chatGPTWebDependencyMutationToken)
			child := newChatGPTWebDependencyMutationToken(m, parent, unlockNested)
			return context.WithValue(ctx, chatGPTWebDependencyMutationContextKey{}, child), child.unlock, nil
		}
	}
	lockRequired := force || authRelevantToChatGPTWebDependencyIndex(incoming)
	if !lockRequired && strings.TrimSpace(authID) != "" {
		m.mu.RLock()
		lockRequired = authRelevantToChatGPTWebDependencyIndex(m.credentials.get(strings.TrimSpace(authID)))
		m.mu.RUnlock()
	}
	if !lockRequired {
		return ctx, func() {}, nil
	}
	if errLock := m.chatGPTWebDependencyMutation.lock(ctx); errLock != nil {
		return ctx, nil, errLock
	}
	parent, _ := ctx.Value(chatGPTWebDependencyMutationContextKey{}).(*chatGPTWebDependencyMutationToken)
	token := newChatGPTWebDependencyMutationToken(m, parent, m.chatGPTWebDependencyMutation.unlock)
	lockedCtx := context.WithValue(ctx, chatGPTWebDependencyMutationContextKey{}, token)
	return lockedCtx, token.unlock, nil
}

// WithChatGPTWebDependencyMutation serializes a dependency graph decision with
// all Codex and ChatGPT Web credential mutations performed through lockedCtx.
func (m *Manager) WithChatGPTWebDependencyMutation(ctx context.Context, operation func(context.Context) error) error {
	if operation == nil {
		return nil
	}
	if m == nil {
		return operation(ctx)
	}
	lockedCtx, unlock, errLock := m.lockChatGPTWebDependencyMutationContext(ctx, "", nil, true)
	if errLock != nil {
		return errLock
	}
	defer unlock()
	return operation(lockedCtx)
}

// BuildChatGPTWebDependencyGraph builds an immutable dependency view from auth snapshots.
func BuildChatGPTWebDependencyGraph(auths []*Auth) *ChatGPTWebDependencyGraph {
	graph := &ChatGPTWebDependencyGraph{
		sourcesByUID:    make(map[string]*Auth),
		duplicateUIDs:   make(map[string]struct{}),
		dependentsByUID: make(map[string][]*Auth),
	}
	for _, auth := range auths {
		if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
			continue
		}
		uid := ChatGPTWebCredentialUID(auth)
		if uid == "" {
			continue
		}
		if _, exists := graph.sourcesByUID[uid]; exists {
			delete(graph.sourcesByUID, uid)
			graph.duplicateUIDs[uid] = struct{}{}
			continue
		}
		if _, duplicate := graph.duplicateUIDs[uid]; !duplicate {
			graph.sourcesByUID[uid] = auth
		}
	}
	for _, auth := range auths {
		uid := ChatGPTWebLinkedSourceUID(auth)
		if uid == "" {
			continue
		}
		if source := graph.sourcesByUID[uid]; source != nil && !ChatGPTWebLinkedSourceMatches(auth, source) {
			continue
		}
		graph.dependentsByUID[uid] = append(graph.dependentsByUID[uid], auth)
	}
	for uid := range graph.dependentsByUID {
		sort.Slice(graph.dependentsByUID[uid], func(i, j int) bool {
			return graph.dependentsByUID[uid][i].ID < graph.dependentsByUID[uid][j].ID
		})
	}
	return graph
}

// ChatGPTWebCredentialUID returns the stable credential UID stored on an auth.
func ChatGPTWebCredentialUID(auth *Auth) string {
	if auth == nil {
		return ""
	}
	return chatGPTWebIdentityMetadataString(auth.Metadata, chatGPTWebCredentialUIDKey)
}

// ChatGPTWebLinkedSourceUID returns the Codex source UID for a linked Web auth.
func ChatGPTWebLinkedSourceUID(auth *Auth) string {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), "chatgpt-web") ||
		!strings.EqualFold(chatGPTWebIdentityMetadataString(auth.Metadata, chatGPTWebRefreshStrategyKey), "codex_source") {
		return ""
	}
	return chatGPTWebIdentityMetadataString(auth.Metadata, chatGPTWebSourceCredentialUIDKey)
}

// ChatGPTWebLinkedSourceID returns the runtime ID of a linked Codex source.
func ChatGPTWebLinkedSourceID(auth *Auth) string {
	if ChatGPTWebLinkedSourceUID(auth) == "" {
		return ""
	}
	return chatGPTWebIdentityMetadataString(auth.Metadata, chatGPTWebSourceAuthIDKey)
}

// ChatGPTWebActiveDependencyReservations returns unexpired linked credential
// reservations. Reservations are transient and are not a second dependency
// index; persisted Web credentials remain the authoritative dependency source.
func ChatGPTWebActiveDependencyReservations(auth *Auth, now time.Time) []ChatGPTWebDependencyReservation {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") || auth.Metadata == nil {
		return nil
	}
	now = now.UTC()
	reservations := parseChatGPTWebDependencyReservations(auth.Metadata[chatGPTWebDependencyReservationsKey])
	active := make([]ChatGPTWebDependencyReservation, 0, len(reservations))
	seen := make(map[string]struct{}, len(reservations))
	for _, reservation := range reservations {
		expiresAt, errParse := time.Parse(time.RFC3339Nano, strings.TrimSpace(reservation.ExpiresAt))
		if errParse != nil || !expiresAt.After(now) {
			continue
		}
		reservation.ID = strings.TrimSpace(reservation.ID)
		reservation.AuthID = strings.TrimSpace(reservation.AuthID)
		reservation.CredentialUID = strings.TrimSpace(reservation.CredentialUID)
		if reservation.AuthID == "" || reservation.CredentialUID == "" {
			continue
		}
		reservation.ExpiresAt = expiresAt.UTC().Format(time.RFC3339Nano)
		key := reservation.ID
		if key == "" {
			key = reservation.AuthID + "\x00" + reservation.CredentialUID
		}
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		active = append(active, reservation)
	}
	sort.Slice(active, func(i, j int) bool {
		if active[i].AuthID != active[j].AuthID {
			return active[i].AuthID < active[j].AuthID
		}
		return active[i].CredentialUID < active[j].CredentialUID
	})
	return active
}

func parseChatGPTWebDependencyReservations(value any) []ChatGPTWebDependencyReservation {
	if value == nil {
		return nil
	}
	payload, errMarshal := json.Marshal(value)
	if errMarshal != nil {
		return nil
	}
	var reservations []ChatGPTWebDependencyReservation
	if errUnmarshal := json.Unmarshal(payload, &reservations); errUnmarshal != nil {
		return nil
	}
	return reservations
}

func setChatGPTWebDependencyReservations(auth *Auth, reservations []ChatGPTWebDependencyReservation) {
	if auth == nil {
		return
	}
	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	if len(reservations) == 0 {
		delete(auth.Metadata, chatGPTWebDependencyReservationsKey)
		return
	}
	auth.Metadata[chatGPTWebDependencyReservationsKey] = reservations
}

func addChatGPTWebDependencyReservation(auth *Auth, reservation ChatGPTWebDependencyReservation, now time.Time) *Auth {
	updated := auth.Clone()
	reservations := ChatGPTWebActiveDependencyReservations(updated, now)
	for _, current := range reservations {
		if chatGPTWebDependencyReservationMatches(current, reservation) {
			setChatGPTWebDependencyReservations(updated, reservations)
			return updated
		}
	}
	reservations = append(reservations, reservation)
	setChatGPTWebDependencyReservations(updated, reservations)
	return updated
}

func chatGPTWebDependencyReservationMatches(current, expected ChatGPTWebDependencyReservation) bool {
	currentID := strings.TrimSpace(current.ID)
	expectedID := strings.TrimSpace(expected.ID)
	if currentID != "" || expectedID != "" {
		return currentID != "" && currentID == expectedID
	}
	return strings.TrimSpace(current.AuthID) == strings.TrimSpace(expected.AuthID) &&
		strings.TrimSpace(current.CredentialUID) == strings.TrimSpace(expected.CredentialUID)
}

func chatGPTWebDependencyReservationExists(auth *Auth, expected ChatGPTWebDependencyReservation) bool {
	if auth == nil || auth.Metadata == nil {
		return false
	}
	for _, current := range parseChatGPTWebDependencyReservations(auth.Metadata[chatGPTWebDependencyReservationsKey]) {
		if chatGPTWebDependencyReservationMatches(current, expected) {
			return true
		}
	}
	return false
}

func chatGPTWebActiveDependencyReservationExists(auth *Auth, expected ChatGPTWebDependencyReservation, now time.Time) bool {
	for _, current := range ChatGPTWebActiveDependencyReservations(auth, now) {
		if chatGPTWebDependencyReservationMatches(current, expected) {
			return true
		}
	}
	return false
}

func renewChatGPTWebDependencyReservation(auth *Auth, expected ChatGPTWebDependencyReservation, now time.Time) (*Auth, ChatGPTWebDependencyReservation, bool) {
	if !chatGPTWebActiveDependencyReservationExists(auth, expected, now) {
		return auth, ChatGPTWebDependencyReservation{}, false
	}
	renewed := expected
	renewed.ID = strings.TrimSpace(renewed.ID)
	renewed.AuthID = strings.TrimSpace(renewed.AuthID)
	renewed.CredentialUID = strings.TrimSpace(renewed.CredentialUID)
	renewed.ExpiresAt = now.UTC().Add(chatGPTWebDependencyReservationTTL).Format(time.RFC3339Nano)
	reservations := ChatGPTWebActiveDependencyReservations(auth, now)
	remaining := make([]ChatGPTWebDependencyReservation, 0, len(reservations)+1)
	for _, current := range reservations {
		if !chatGPTWebDependencyReservationMatches(current, expected) {
			remaining = append(remaining, current)
		}
	}
	remaining = append(remaining, renewed)
	updated := auth.Clone()
	setChatGPTWebDependencyReservations(updated, remaining)
	return updated, renewed, true
}

func removeExactChatGPTWebDependencyReservation(auth *Auth, expected ChatGPTWebDependencyReservation, now time.Time) (*Auth, bool) {
	if !chatGPTWebDependencyReservationExists(auth, expected) {
		return auth, false
	}
	reservations := ChatGPTWebActiveDependencyReservations(auth, now)
	remaining := make([]ChatGPTWebDependencyReservation, 0, len(reservations))
	for _, current := range reservations {
		if !chatGPTWebDependencyReservationMatches(current, expected) {
			remaining = append(remaining, current)
		}
	}
	updated := auth.Clone()
	setChatGPTWebDependencyReservations(updated, remaining)
	return updated, true
}

// ChatGPTWebLinkedSourceMatches validates a linked Web credential against the
// source ID, stable UID, and stored account identity when one is available.
func ChatGPTWebLinkedSourceMatches(dependent, source *Auth) bool {
	if dependent == nil || source == nil ||
		!strings.EqualFold(strings.TrimSpace(source.Provider), "codex") ||
		ChatGPTWebLinkedSourceUID(dependent) == "" ||
		ChatGPTWebLinkedSourceUID(dependent) != ChatGPTWebCredentialUID(source) ||
		ChatGPTWebLinkedSourceID(dependent) != source.ID {
		return false
	}
	reference := chatGPTWebIdentityMetadataString(dependent.Metadata, "source_identity")
	if reference == "" {
		return true
	}
	candidate := source.Clone()
	candidate.Provider = "chatgpt-web"
	return ChatGPTWebCredentialReferenceMatches(reference, candidate)
}

// ChatGPTWebAuthRetainedForDependents reports whether a Codex auth is pending deletion.
func ChatGPTWebAuthRetainedForDependents(auth *Auth) bool {
	return auth != nil && strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") &&
		strings.EqualFold(chatGPTWebIdentityMetadataString(auth.Metadata, chatGPTWebDeletionStateKey), ChatGPTWebDeletionStateRetained)
}

func normalizeChatGPTWebDependencyState(auth *Auth) {
	if !ChatGPTWebAuthRetainedForDependents(auth) {
		return
	}
	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	auth.Metadata["disabled"] = true
	auth.Disabled = true
	auth.Status = StatusDisabled
	auth.StatusMessage = ChatGPTWebDeletionStateRetained
}

// SourceByUID resolves a unique Codex source. The second result reports ambiguity.
func (graph *ChatGPTWebDependencyGraph) SourceByUID(uid string) (*Auth, bool) {
	if graph == nil {
		return nil, false
	}
	uid = strings.TrimSpace(uid)
	if _, duplicate := graph.duplicateUIDs[uid]; duplicate {
		return nil, true
	}
	return graph.sourcesByUID[uid], false
}

// DependentsForSource returns linked Web auths and whether the source UID is ambiguous.
func (graph *ChatGPTWebDependencyGraph) DependentsForSource(source *Auth) ([]*Auth, bool) {
	uid := ChatGPTWebCredentialUID(source)
	if graph == nil || uid == "" {
		return nil, false
	}
	if _, duplicate := graph.duplicateUIDs[uid]; duplicate {
		return nil, true
	}
	dependents := graph.dependentsByUID[uid]
	return append([]*Auth(nil), dependents...), false
}
