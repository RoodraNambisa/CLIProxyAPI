package usage

import (
	"context"
	"errors"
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
	CorrelationIDs
	ImageAggregation ImageAggregation
	Execution        ExecutionInfo   `json:"execution,omitzero"`
	AttemptDetails   *AttemptHistory `json:"attempt_details,omitempty"`

	Provider             string
	Model                string
	APIKey               string
	AuthID               string
	AuthIndex            string
	Source               string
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
	// Generate is false for explicit prewarm requests; nil retains the legacy true default.
	Generate *bool
	// Auxiliary marks a secondary model token/cost allocation for the same
	// downstream request. Auxiliary records do not represent another request.
	Auxiliary               bool
	FailureStage            string
	ErrorCode               string
	StatusCode              int
	UpstreamStatusCode      int
	ErrorType               string
	ErrorMessage            string
	ErrorResponse           string
	RequestID               string
	UpstreamRequestID       string
	CredentialSelected      bool
	UpstreamCommitted       bool
	AuthRequestSlotConsumed bool
	Detail                  Detail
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

// Plugin consumes usage records serially, in registration order. A callback
// must not wait for its own dispatcher (Barrier or a blocking Publish). Use
// TryPublish for synchronous feedback to the same manager.
type Plugin interface {
	HandleUsage(ctx context.Context, record Record)
}

type queueItem struct {
	ctx     context.Context
	record  Record
	barrier chan struct{}
}

// ErrManagerClosed is returned when work cannot be queued after shutdown.
var ErrManagerClosed = errors.New("usage: manager is closed")

const defaultQueueCapacity = 512

// Manager delivers queued usage records to registered plugins in FIFO order.
type Manager struct {
	mu      sync.Mutex
	ready   *sync.Cond
	space   *sync.Cond
	waiting int
	started bool
	closed  bool
	plugins []Plugin

	// Only the worker removes records. The in-flight record is outside the ring.
	queue         []queueItem
	head          int
	size          int
	active        bool
	activeBarrier chan struct{}
	generateFlags []bool
}

// NewManager limits the number of waiting records to buffer. Non-positive
// sizes select the same capacity as the default manager.
func NewManager(buffer int) *Manager {
	if buffer <= 0 {
		buffer = defaultQueueCapacity
	}
	m := &Manager{queue: make([]queueItem, buffer)}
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
		m.queue = nil
		m.plugins = nil
	}
	m.mu.Unlock()

	// Publish has no error result. Report shutdown rejections once, without
	// exposing any request data or invoking log hooks under the queue lock.
	if rejected > 0 {
		log.WithField("count", rejected).Warn("usage: dispatcher stopped before waiting publishers could enqueue")
	}
}

// Register appends a plugin to the delivery list.
func (m *Manager) Register(plugin Plugin) {
	if m == nil || plugin == nil {
		return
	}
	m.mu.Lock()
	if !m.closed {
		m.plugins = append(m.plugins, plugin)
	}
	m.mu.Unlock()
}

// Publish waits for space while the manager is open. The context travels with
// the record, so cancellation (including a client disconnect) cannot lose usage.
// Stop rejects calls still waiting for space. Records with no plugins at
// dispatch time are discarded as before.
func (m *Manager) Publish(ctx context.Context, record Record) {
	m.enqueue(ctx, &record, true)
}

// TryPublish returns false if closed or no unreserved space is available.
// It lets a plugin handle backpressure without waiting on its own callback.
func (m *Manager) TryPublish(ctx context.Context, record Record) bool {
	return m.enqueue(ctx, &record, false)
}

func (m *Manager) enqueue(ctx context.Context, record *Record, wait bool) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	if m.size == len(m.queue) || m.waiting > 0 {
		if !wait {
			return false
		}
		// Reserve space for existing waiters. Only one is woken at a time,
		// so neither new arrivals nor later waiters can race it to the slot.
		m.waiting++
		m.space.Wait()
		m.waiting--
		if m.closed {
			return false
		}
	}
	m.startLocked()

	// Each plugin may retain the flag past slot reuse. Allocate independent
	// flags in small batches and never recycle a published pointer.
	if len(m.generateFlags) == 0 {
		m.generateFlags = make([]bool, 256)
	}
	m.generateFlags[0] = GenerateEnabled(record.Generate)
	record.Generate = &m.generateFlags[0]
	m.generateFlags = m.generateFlags[1:]
	if media := record.Detail.ModalityTokens.Clone(); media != nil {
		record.Detail.ModalityTokens = *media
	}
	tail := (m.head + m.size) % len(m.queue)
	m.queue[tail] = queueItem{ctx: ctx, record: *record}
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
	signal := &m.activeBarrier
	if m.size > 0 {
		tail := (m.head + m.size - 1) % len(m.queue)
		signal = &m.queue[tail].barrier
	}
	if *signal == nil {
		*signal = make(chan struct{})
	}
	done := *signal
	m.mu.Unlock()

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
			m.queue = nil
			m.generateFlags = nil
			m.plugins = nil
			m.mu.Unlock()
			return
		}
		item := m.queue[m.head]
		m.queue[m.head] = queueItem{}
		m.head = (m.head + 1) % len(m.queue)
		// Start a handoff only when leaving a full ring. If more slots
		// open, the admitted publisher wakes the next waiter.
		if m.size == len(m.queue) && m.waiting > 0 {
			m.space.Signal()
		}
		m.size--
		m.active = true
		m.activeBarrier = item.barrier
		// Register only appends. The existing prefix stays immutable while
		// callbacks run without the lock, including reentrant registration.
		plugins := m.plugins
		m.mu.Unlock()

		for _, plugin := range plugins {
			safeInvoke(plugin, item.ctx, item.record)
		}

		m.mu.Lock()
		m.active = false
		if m.activeBarrier != nil {
			close(m.activeBarrier)
			m.activeBarrier = nil
		}
	}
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

// PublishRecord publishes a record using the default manager.
func PublishRecord(ctx context.Context, record Record) {
	DefaultManager().Publish(ctx, annotateImageAggregation(ctx, record))
}

// StartDefault starts the default manager's dispatcher.
func StartDefault(ctx context.Context) { DefaultManager().Start(ctx) }

// StopDefault stops the default manager's dispatcher.
func StopDefault() { DefaultManager().Stop() }
