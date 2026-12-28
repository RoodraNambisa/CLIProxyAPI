package usage

import (
	"context"
	"errors"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

// DefaultServiceTier is used when a request does not specify service_tier.
const DefaultServiceTier = "default"

// AttemptHistory is an immutable, bounded breakdown of an actual retry.
type AttemptHistory = executor.AttemptHistory

// Record contains the usage statistics captured for a single provider request.
type Record struct {
	Media *MediaUsage `json:"media_usage,omitempty"`
	CorrelationIDs
	ImageAggregation ImageAggregation
	Persistent       PersistentInfo  `json:"persistent,omitzero"`
	Execution        ExecutionInfo   `json:"execution,omitzero"`
	UpstreamTarget   string          `json:"upstream_target,omitempty"`
	AttemptDetails   *AttemptHistory `json:"attempt_details,omitempty"`

	Provider             string
	Model                string
	APIKey               string
	AuthID               string
	AuthIndex            string
	Source               string
	SourceIsAccount      bool // The source came from account metadata, never a key fallback.
	RequestServiceTier   string
	ServiceTierSource    string
	EffectiveServiceTier string
	ReasoningEffort      string
	WorkMode             string
	ResponseModel        string
	ResponseServiceTier  string
	RequestedAt          time.Time
	Latency              time.Duration
	// TTFT measures actual model content; FirstPacketLatency is recorded separately.
	TTFT               time.Duration
	FirstPacketLatency time.Duration
	Failed             bool
	// Stream describes the logical client response mode, independently of the upstream transport.
	Stream            bool
	UpstreamTransport Transport `json:"upstream_transport,omitempty"`
	// PreviousEffort is only the setting of an explicitly linked parent.
	PreviousEffort Effort `json:"previous_effort,omitempty"`
	// Auxiliary marks a secondary model token/cost allocation for the same
	// downstream request. Auxiliary records do not represent another request.
	Auxiliary               bool
	CredentialSelected      bool
	UpstreamCommitted       bool
	AuthRequestSlotConsumed bool
	// Generate is false for explicit prewarm requests; nil retains the legacy true default.
	Generate           *bool
	FailureStage       string
	ErrorCode          string
	StatusCode         int
	UpstreamStatusCode int
	ErrorType          string
	ErrorMessage       string
	ErrorResponse      string
	RequestID          string
	UpstreamRequestID  string
	Detail             Detail
}

// Detail holds the token usage breakdown.
type Detail struct {
	ModalityTokens
	// InputTokens and OutputTokens are inclusive billing totals. The cache and
	// reasoning fields below are subsets retained for usage breakdowns.
	InputTokens         int64
	OutputTokens        int64
	ReasoningTokens     int64
	CachedTokens        int64
	CacheCreationTokens int64
	TotalTokens         int64
	ResponseServiceTier string
	ResponseModel       string
}

type serviceTierContextKey struct{}

// WithServiceTier stores the client-requested service tier for usage sinks.
func WithServiceTier(ctx context.Context, tier string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	tier = strings.TrimSpace(tier)
	if tier == "" {
		tier = DefaultServiceTier
	}
	return context.WithValue(ctx, serviceTierContextKey{}, tier)
}

// ServiceTierFromContext returns the client-requested service tier stored in ctx.
func ServiceTierFromContext(ctx context.Context) string {
	if ctx == nil {
		return DefaultServiceTier
	}
	value, _ := ctx.Value(serviceTierContextKey{}).(string)
	value = strings.TrimSpace(value)
	if value == "" {
		return DefaultServiceTier
	}
	return value
}

// Plugin consumes usage records serially, in registration order. Use TryPublish
// for feedback and never wait for another goroutine to publish to this manager.
// Treat the record and its referenced data as read-only.
type Plugin interface {
	HandleUsage(ctx context.Context, record Record)
}

type queueItem struct {
	ctx      context.Context
	record   Record
	barrier  chan struct{}
	filtered bool
}

// ErrManagerClosed is returned when work cannot be queued after shutdown.
var ErrManagerClosed = errors.New("usage: manager is closed")

// ErrPluginWouldBlock indicates a synchronous wait from a usage callback.
var ErrPluginWouldBlock = errors.New("usage: cannot wait for dispatch from a plugin callback")

const defaultQueueCapacity = 512

// Manager delivers queued usage records to registered plugins in FIFO order.
type Manager struct {
	mu            sync.Mutex
	ready         *sync.Cond
	space         *sync.Cond
	waiting       int
	started       bool
	closed        bool
	drained       chan struct{}
	plugins       []Plugin
	contextFilter func(context.Context) context.Context

	// Only the worker removes records. The in-flight record is outside the ring.
	capacity       int
	queue          []queueItem
	head           int
	size           int
	active         bool
	externalActive bool
	activeBarrier  chan struct{}
	generateFlags  []bool

	// A synchronous callback cannot wait for its own full ring. One extra
	// record can be handed off at the next dequeue without growing the ring.
	feedback       *queueItem
	feedbackWarned bool
}

// NewManager limits the regular queue to buffer records, plus one reserved
// callback feedback slot. Non-positive sizes select the default capacity.
func NewManager(buffer int) *Manager {
	if buffer <= 0 {
		buffer = defaultQueueCapacity
	}
	m := &Manager{capacity: buffer, drained: make(chan struct{})}
	m.ready = sync.NewCond(&m.mu)
	m.space = sync.NewCond(&m.mu)
	return m
}

// Start launches the dispatcher once. Only Stop ends dispatch, so canceling
// the caller's context cannot orphan accepted records or blocked publishers.
func (m *Manager) Start(_ context.Context) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.startLocked()
	m.mu.Unlock()
}

func (m *Manager) startLocked() {
	if !m.started && !m.closed {
		m.started = true
		go m.run()
	}
}

// Stop closes admission and wakes blocked publishers. Accepted records drain
// asynchronously, so a plugin can call Stop from HandleUsage.
func (m *Manager) Stop() {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	rejected := m.waiting
	m.ready.Signal()
	m.space.Broadcast()
	if !m.started {
		m.finishLocked()
	}
	m.mu.Unlock()

	// Publish has no error result. Report shutdown rejections once, without
	// exposing any request data or invoking log hooks under the queue lock.
	if rejected > 0 {
		log.WithField("count", rejected).Warn("usage: dispatcher stopped before waiting publishers could enqueue")
	}
}

func (m *Manager) finishLocked() {
	m.queue = nil
	m.generateFlags = nil
	m.plugins = nil
	m.contextFilter = nil
	close(m.drained)
}

// StopAndDrain closes admission and waits for every accepted callback, even if
// Stop already ran. Cancellation only ends this wait. Another caller may join
// the same drain later. A plugin callback initiates Stop but receives
// ErrPluginWouldBlock instead of waiting on itself.
func (m *Manager) StopAndDrain(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.Stop()
	select {
	case <-m.drained:
		return nil
	default:
	}
	if m.InPluginCallback() {
		return ErrPluginWouldBlock
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-m.drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Register appends a plugin to the delivery list.
func (m *Manager) Register(plugin Plugin) {
	m.register(plugin, nil)
}

func (m *Manager) register(plugin Plugin, filter func(context.Context) context.Context) {
	if m == nil || plugin == nil {
		return
	}
	m.mu.Lock()
	if !m.closed {
		m.plugins = append(m.plugins, plugin)
		if len(m.plugins) == 1 {
			m.contextFilter = filter
		} else {
			m.contextFilter = nil
		}
	}
	m.mu.Unlock()
}

// Publish waits for space while the manager is open. The context travels with
// the record, so cancellation (including a client disconnect) cannot lose usage.
// Stop rejects calls still waiting for space. Records with no plugins at
// dispatch time are discarded as before. A synchronous plugin callback never
// waits: when full, it may use one extra slot unless publishers are already
// waiting. Further feedback is rejected. Use TryPublish to detect backpressure.
func (m *Manager) Publish(ctx context.Context, record Record) {
	m.enqueue(ctx, &record, true)
}

// TryPublish returns false if closed or no unreserved space is available.
// It lets a plugin handle backpressure without waiting on its own callback.
func (m *Manager) TryPublish(ctx context.Context, record Record) bool {
	return m.enqueue(ctx, &record, false)
}

func (m *Manager) fullLocked() bool {
	return m.size == m.capacity || m.waiting > 0
}

func (m *Manager) enqueue(ctx context.Context, record *Record, wait bool) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	if m.closed || (!wait && m.fullLocked()) {
		m.mu.Unlock()
		return false
	}
	filtered := false
	if filter := m.contextFilter; filter != nil {
		m.mu.Unlock()
		snapshot := filterContext(filter, ctx)
		m.mu.Lock()
		if m.contextFilter != nil {
			// Commit the recipient and release the original context before
			// waiting. Later registrations cannot consume this snapshot.
			ctx = snapshot
			filtered = true
		}
	}
	// Only an external callback could be waiting on its own dispatcher.
	// Inspect its caller outside the lock, then recheck admission below.
	callback := false
	if wait && m.externalActive && m.fullLocked() {
		m.mu.Unlock()
		callback = InPluginCallback()
		m.mu.Lock()
	}
	if m.closed {
		m.mu.Unlock()
		return false
	}
	feedback := false
	if m.fullLocked() {
		if !wait {
			m.mu.Unlock()
			return false
		}
		if callback {
			if m.feedback != nil || m.waiting > 0 {
				warn := !m.feedbackWarned
				m.feedbackWarned = true
				m.mu.Unlock()
				if warn {
					log.Warn("usage: rejected synchronous plugin feedback under backpressure; use TryPublish")
				}
				return false
			}
			feedback = true
		} else {
			// One publisher at a time inherits the slot reserved for waiters.
			m.waiting++
			m.space.Wait()
			m.waiting--
			if m.closed {
				m.mu.Unlock()
				return false
			}
		}
	}
	defer m.mu.Unlock()
	m.startLocked()
	// An unused SDK default or an idle service should not retain a ring of
	// large records. Capacity and admission are fixed before allocation.
	if m.queue == nil {
		m.queue = make([]queueItem, m.capacity)
	}

	// Each plugin may retain the flag past slot reuse. Allocate independent
	// flags in small batches and never recycle a published pointer.
	if len(m.generateFlags) == 0 {
		m.generateFlags = make([]bool, 256)
	}
	m.generateFlags[0] = GenerateEnabled(record.Generate)
	record.Generate = &m.generateFlags[0]
	m.generateFlags = m.generateFlags[1:]
	if record.Media != nil {
		snapshot := *record.Media
		record.Media = &snapshot
	}
	if media := record.Detail.ModalityTokens.Clone(); media != nil {
		record.Detail.ModalityTokens = *media
	}
	if feedback {
		m.feedback = &queueItem{ctx: ctx, record: *record, filtered: filtered}
		return true
	}
	tail := (m.head + m.size) % len(m.queue)
	m.queue[tail] = queueItem{ctx: ctx, record: *record, filtered: filtered}
	m.size++
	if m.size == 1 {
		m.ready.Signal()
	}
	if m.waiting > 0 && m.size < len(m.queue) {
		m.space.Signal()
	}
	return true
}

// Barrier waits for all records accepted before this call. Waiters share a
// completion signal on the last such record, even when the queue is full.
func (m *Manager) Barrier(ctx context.Context) error {
	if m == nil {
		return ErrManagerClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	canceled := ctx.Err() != nil
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return ErrManagerClosed
	}
	if canceled || (m.size == 0 && !m.active) {
		m.mu.Unlock()
		return ctx.Err()
	}
	externalActive := m.externalActive
	signal := &m.activeBarrier
	if m.feedback != nil {
		signal = &m.feedback.barrier
	} else if m.size > 0 {
		tail := (m.head + m.size - 1) % len(m.queue)
		signal = &m.queue[tail].barrier
	}
	if *signal == nil {
		*signal = make(chan struct{})
	}
	done := *signal
	m.mu.Unlock()

	if externalActive && InPluginCallback() {
		return ErrPluginWouldBlock
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
	return ctx.Err()
}

func (m *Manager) run() {
	m.mu.Lock()
	for {
		for m.size == 0 && !m.closed {
			m.ready.Wait()
		}
		if m.size == 0 {
			m.finishLocked()
			m.mu.Unlock()
			return
		}
		item := m.queue[m.head]
		if m.feedback != nil {
			// The ring is full. Its old head becomes the new FIFO tail.
			m.queue[m.head] = *m.feedback
			m.feedback = nil
		} else {
			m.queue[m.head] = queueItem{}
			// Start a handoff only when leaving a full ring. If more slots
			// open, the admitted publisher wakes the next waiter.
			if m.size == len(m.queue) && m.waiting > 0 {
				m.space.Signal()
			}
			m.size--
		}
		m.head = (m.head + 1) % len(m.queue)
		m.active = true
		m.activeBarrier = item.barrier
		// Register only appends. The existing prefix stays immutable while
		// callbacks run without the lock, including reentrant registration.
		plugins := m.plugins
		if item.filtered {
			// A later subscriber must never receive a reduced request context.
			plugins = plugins[:1]
		}
		m.externalActive = !item.filtered && m.contextFilter == nil && len(plugins) != 0
		m.mu.Unlock()

		for _, plugin := range plugins {
			safeInvoke(plugin, item.ctx, item.record)
		}

		m.mu.Lock()
		m.active = false
		m.externalActive = false
		if m.activeBarrier != nil {
			close(m.activeBarrier)
			m.activeBarrier = nil
		}
	}
}

// InPluginCallback checks for a possible synchronous dependency on this
// dispatcher. The sole filtered sink is non-reentrant and needs no stack walk.
func (m *Manager) InPluginCallback() bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	externalActive := m.externalActive
	m.mu.Unlock()
	return externalActive && InPluginCallback()
}

// InPluginCallback reports whether the current call is synchronous feedback
// from a usage plugin. Only potentially blocking paths inspect the stack.
// Plugins may replace or share contexts, so a context marker cannot reliably
// distinguish a callback from an unrelated publisher.
func InPluginCallback() bool {
	entry := reflect.ValueOf(safeInvoke).Pointer()
	var pcs [32]uintptr
	for skip := 2; ; skip += len(pcs) {
		n := runtime.Callers(skip, pcs[:])
		frames := runtime.CallersFrames(pcs[:n])
		for {
			frame, more := frames.Next()
			if frame.Entry == entry {
				return true
			}
			if !more {
				break
			}
		}
		if n < len(pcs) {
			return false
		}
	}
}

// A faulty optional filter must not interrupt the request or drop its usage.
func filterContext(filter func(context.Context) context.Context, ctx context.Context) (filtered context.Context) {
	defer func() {
		if recover() != nil {
			filtered = ctx
			log.Warn("usage: context filter panicked, preserving the original context")
		}
	}()
	return filter(ctx)
}

func safeInvoke(plugin Plugin, ctx context.Context, record Record) {
	defer func() {
		if r := recover(); r != nil {
			log.Errorf("usage: plugin panic recovered: %v", r)
		}
	}()
	plugin.HandleUsage(ctx, record)
}

var defaultManager = NewManager(defaultQueueCapacity)

// DefaultManager returns the global usage manager instance.
func DefaultManager() *Manager { return defaultManager }

// RegisterPlugin registers a plugin on the default manager.
func RegisterPlugin(plugin Plugin) { DefaultManager().Register(plugin) }

// RegisterDefaultPluginWithContextFilter registers a plugin on the default
// manager. While it is the sole plugin, filter may replace each request context
// with a smaller snapshot before queuing. It runs synchronously on publishers
// and must be concurrency-safe. The sole filtered plugin must not synchronously
// call back into dispatch. Later plugins only see unfiltered records, including
// when a filtered publisher is still waiting for space.
func RegisterDefaultPluginWithContextFilter(plugin Plugin, filter func(context.Context) context.Context) {
	DefaultManager().register(plugin, filter)
}

// PublishRecord publishes a record using the default manager.
func PublishRecord(ctx context.Context, record Record) {
	ManagerFromContext(ctx).Publish(ctx, annotateImageAggregation(ctx, record))
}

// StartDefault starts the default manager's dispatcher.
func StartDefault(ctx context.Context) { DefaultManager().Start(ctx) }

// StopDefault stops the default manager's dispatcher.
func StopDefault() { DefaultManager().Stop() }
