package usage

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// RequestStatistics maintains aggregated request metrics in memory.
type RequestStatistics struct {
	disabled    atomic.Bool
	snapshotMu  sync.Mutex
	retentionMu sync.Mutex
	mu          sync.RWMutex

	batch    *usageBatcher
	memory   memoryRetention
	archive  *usageArchive
	spooling *archiveCapture

	window  retainedWindow
	history historyState
	queries usageQueries
}

// These counters and receipts belong to the store, not a set of rows.
// Advancing generation prevents a late restore from undoing destructive
// history changes made since loading began.
type historyState struct {
	version, saved  uint64
	generation      uint64
	consumedPending string
	disk            diskWindowState
	restoreRemovals map[string]struct{}
}

// Pages are scoped to a particular store and view of its data. Never move a
// page generation or the cache mutex between stores.
type usageQueries struct {
	generation uint64
	failures   failureQueryCache
}

func (q *usageQueries) resetLocked() {
	q.generation++
	q.invalidateFailuresLocked()
}

type legacyHourKey struct {
	StartUnix int64
	Day       string
	Hour      int
}

type legacyHourStats struct {
	Requests int64
	Tokens   int64
	Rows     int
}

type usageSeriesKey struct {
	API   string
	Model string
}

// apiStats holds metrics for one API dimension, which can include both
// client keys and fallback identifiers with the same spelling.
type apiStats struct {
	Timing        performanceTotals
	TotalRequests int64
	SuccessCount  int64
	FailureCount  int64
	TotalTokens   int64
	Tokens        TokenStats
	LastUsedAt    time.Time
	Models        map[string]*modelStats

	fallbackRequests int64
	uncountedCallers int64
}

// modelStats holds aggregated metrics for a specific model within an API.
type modelStats struct {
	Timing        performanceTotals
	TotalRequests int64
	SuccessCount  int64
	FailureCount  int64
	TotalTokens   int64
	Tokens        TokenStats
	LastUsedAt    time.Time
	Details       []RequestDetail
}

type authStats struct {
	Timing        performanceTotals
	Rows          int
	TotalRequests int64
	SuccessCount  int64
	FailureCount  int64
	TotalTokens   int64
	Tokens        TokenStats
	LastUsedAt    time.Time
	Models        map[string]*authModelStats
}

type authModelStats struct {
	Timing performanceTotals
	costAggregateStats
	missingTier uint32
	Rows        int
	LastUsedAt  time.Time
}

// RequestDetail stores the timestamp, latency, and token usage for a single request.
type RequestDetail struct {
	Media *coreusage.MediaUsage `json:"media_usage,omitempty"`
	coreusage.CorrelationIDs
	ImageAggregation coreusage.ImageAggregation `json:"image_aggregation,omitzero"`
	Persistent       coreusage.PersistentInfo   `json:"persistent,omitzero"`
	Execution        coreusage.ExecutionInfo    `json:"execution,omitzero"`
	UpstreamTarget   string                     `json:"upstream_target,omitempty"`
	AttemptDetails   *coreusage.AttemptHistory  `json:"attempt_details,omitempty"`

	Timestamp            time.Time  `json:"timestamp"`
	LatencyMs            int64      `json:"latency_ms"`
	TTFTMs               int64      `json:"ttft_ms,omitempty"`
	FirstPacketMs        int64      `json:"first_packet_ms,omitempty"`
	Source               string     `json:"source"`
	ClientIP             string     `json:"client_ip"`
	RequestMethod        string     `json:"request_method,omitempty"`
	RequestPath          string     `json:"request_path,omitempty"`
	AuthIndex            string     `json:"auth_index"`
	RequestServiceTier   string     `json:"request_service_tier,omitempty"`
	ServiceTierSource    string     `json:"service_tier_source,omitempty"`
	EffectiveServiceTier string     `json:"effective_service_tier,omitempty"`
	ReasoningEffort      string     `json:"reasoning_effort,omitempty"`
	WorkMode             string     `json:"work_mode,omitempty"`
	ResponseModel        string     `json:"response_model,omitempty"`
	ResponseServiceTier  string     `json:"response_service_tier,omitempty"`
	Tokens               TokenStats `json:"tokens"`

	// Keep the flags together so retry evidence uses the existing padding.
	Failed         bool `json:"failed"`
	imageFullInput bool
	// The client response mode is independent of the upstream transport.
	Stream                  bool                `json:"stream,omitempty"`
	UpstreamTransport       coreusage.Transport `json:"upstream_transport,omitempty"`
	PreviousEffort          coreusage.Effort    `json:"previous_effort,omitempty"`
	Auxiliary               bool                `json:"auxiliary,omitempty"`
	CredentialSelected      bool                `json:"credential_selected"`
	UpstreamCommitted       bool                `json:"upstream_committed"`
	AuthRequestSlotConsumed bool                `json:"auth_request_slot_consumed"`
	SourceIsAccount         bool                `json:"source_is_account,omitempty"`
	// True only when the API dimension came from a route, provider or
	// placeholder. An unmarked legacy row may still contain a client key.
	APIFallback bool `json:"api_fallback,omitempty"`

	Generate           *bool  `json:"generate,omitempty"`
	FailureStage       string `json:"failure_stage,omitempty"`
	ErrorCode          string `json:"error_code,omitempty"`
	StatusCode         int    `json:"status_code,omitempty"`
	UpstreamStatusCode int    `json:"upstream_status_code,omitempty"`
	ErrorType          string `json:"error_type,omitempty"`
	ErrorMessage       string `json:"error_message,omitempty"`
	ErrorResponse      string `json:"error_response,omitempty"`
	RequestID          string `json:"request_id,omitempty"`
	UpstreamRequestID  string `json:"upstream_request_id,omitempty"`
	internalID         uint64
}

// TokenStats captures the token usage breakdown for a request.
type TokenStats struct {
	*coreusage.ModalityTokens
	InputTokens         int64 `json:"input_tokens"`
	OutputTokens        int64 `json:"output_tokens"`
	ReasoningTokens     int64 `json:"reasoning_tokens"`
	CachedTokens        int64 `json:"cached_tokens"`
	CacheCreationTokens int64 `json:"cache_creation_tokens"`
	TotalTokens         int64 `json:"total_tokens"`
}

var defaultRequestStatistics = newRequestStatistics(true)

// GetRequestStatistics returns the shared statistics store.
func GetRequestStatistics() *RequestStatistics { return defaultRequestStatistics }

// NewRequestStatistics constructs an empty statistics store.
func NewRequestStatistics() *RequestStatistics {
	return newRequestStatistics(false)
}

func newRequestStatistics(async bool) *RequestStatistics {
	statistics := &RequestStatistics{
		memory: defaultMemoryRetention(),
		window: newRetainedWindow(nil),
		// Page boundaries belong to this store, including across restarts.
		queries: usageQueries{generation: rand.Uint64()},
	}
	if async {
		statistics.batch = newUsageBatcher(statistics)
	}
	return statistics
}

func (s *historyState) changed() {
	s.version++
}
