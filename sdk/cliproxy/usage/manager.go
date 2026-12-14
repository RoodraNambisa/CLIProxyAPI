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

// Plugin consumes usage records emitted by the proxy runtime.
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

// Manager maintains a queue of usage records and delivers them to registered plugins.
type Manager struct {
	once     sync.Once
	stopOnce sync.Once
	cancel   context.CancelFunc

	mu     sync.Mutex
	cond   *sync.Cond
	queue  []queueItem
	closed bool

	pluginsMu sync.RWMutex
	plugins   []Plugin
}

// NewManager constructs a manager with a buffered queue.
func NewManager(buffer int) *Manager {
	m := &Manager{}
	m.cond = sync.NewCond(&m.mu)
	return m
}

// Start launches the background dispatcher. Calling Start multiple times is safe.
func (m *Manager) Start(ctx context.Context) {
	if m == nil {
		return
	}
	m.once.Do(func() {
		if ctx == nil {
			ctx = context.Background()
		}
		workerCtx, cancel := context.WithCancel(ctx)
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			cancel()
			return
		}
		m.cancel = cancel
		m.mu.Unlock()
		go m.run(workerCtx)
	})
}

// Stop stops the dispatcher and drains the queue.
func (m *Manager) Stop() {
	if m == nil {
		return
	}
	m.stopOnce.Do(func() {
		m.mu.Lock()
		m.closed = true
		cancel := m.cancel
		m.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		m.cond.Broadcast()
	})
}

// Register appends a plugin to the delivery list.
func (m *Manager) Register(plugin Plugin) {
	if m == nil || plugin == nil {
		return
	}
	m.pluginsMu.Lock()
	m.plugins = append(m.plugins, plugin)
	m.pluginsMu.Unlock()
}

// Publish enqueues a usage record for processing. If no plugin is registered
// the record will be discarded downstream.
func (m *Manager) Publish(ctx context.Context, record Record) {
	if m == nil {
		return
	}
	// Own the optional field before handing the record to the asynchronous queue.
	record.Generate = GenerateFlag(GenerateEnabled(record.Generate))
	if media := record.Detail.ModalityTokens.Clone(); media != nil {
		record.Detail.ModalityTokens = *media
	}
	// ensure worker is running even if Start was not called explicitly
	m.Start(context.Background())
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.queue = append(m.queue, queueItem{ctx: ctx, record: record})
	m.mu.Unlock()
	m.cond.Signal()
}

// Barrier waits until every item queued before it has been delivered.
func (m *Manager) Barrier(ctx context.Context) error {
	if m == nil {
		return ErrManagerClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	m.Start(context.Background())

	done := make(chan struct{})
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return ErrManagerClosed
	}
	m.queue = append(m.queue, queueItem{barrier: done})
	m.mu.Unlock()
	m.cond.Signal()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Manager) run(ctx context.Context) {
	for {
		m.mu.Lock()
		for !m.closed && len(m.queue) == 0 {
			m.cond.Wait()
		}
		if len(m.queue) == 0 && m.closed {
			m.mu.Unlock()
			return
		}
		item := m.queue[0]
		// Delivered contexts may own large request data. Do not retain them in
		// consumed slots, and release the burst buffer when the queue is empty.
		m.queue[0] = queueItem{}
		if len(m.queue) == 1 {
			m.queue = nil
		} else {
			m.queue = m.queue[1:]
		}
		m.mu.Unlock()
		if item.barrier != nil {
			close(item.barrier)
			continue
		}
		m.dispatch(item)
	}
}

func (m *Manager) dispatch(item queueItem) {
	m.pluginsMu.RLock()
	plugins := make([]Plugin, len(m.plugins))
	copy(plugins, m.plugins)
	m.pluginsMu.RUnlock()
	if len(plugins) == 0 {
		return
	}
	for _, plugin := range plugins {
		if plugin == nil {
			continue
		}
		safeInvoke(plugin, item.ctx, item.record)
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

var defaultManager = NewManager(512)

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
