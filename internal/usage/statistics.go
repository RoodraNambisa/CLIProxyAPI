package usage

import (
	"math/rand/v2"
	"sync"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// RequestStatistics maintains aggregated request metrics in memory.
type RequestStatistics struct {
	retentionMu sync.Mutex
	mu          sync.RWMutex

	batch    *usageBatcher
	memory   memoryRetention
	archive  *usageArchive
	spooling *archiveCapture

	totalRequests  int64
	successCount   int64
	failureCount   int64
	totalTokens    int64
	tokens         TokenStats
	changeCount    uint64
	persistedCount uint64
	// historyGeneration advances on destructive history mutations so a
	// background restore cannot resurrect data cleared or pruned after it began.
	historyGeneration uint64
	consumedPending   string
	disk              diskWindowState
	restoreRemovals   map[string]struct{}

	apis map[string]*apiStats

	auths   map[string]*authStats
	models  map[string]*aggregateStats
	sources map[string]*aggregateStats

	oldestAt            time.Time
	newestAt            time.Time
	dayOnlyFutureOldest time.Time
	dayOnlyFutureNewest time.Time

	requestsByDay   map[string]int64
	requestsByHour  map[int]int64
	tokensByDay     map[string]int64
	tokensByHour    map[int]int64
	tokenRowsByDay  map[string]int64
	tokenRowsByHour map[int]int64

	minuteBuckets     map[int64]*usageAggregateBucket
	hourBuckets       map[int64]*usageAggregateBucket
	dayBuckets        map[int64]*usageAggregateBucket
	detailIndex       []usageDetailRef
	detailIndexDirty  bool
	detailIndexSorted int
	// Sparse companion to detailIndex for the management UI's default
	// delivery view. No extra storage for ordinary requests.
	imageAttempts         []usageDetailRef
	imageAttemptsSorted   int
	queryGeneration       uint64
	failureQueries        failureQueryCache
	detailLocations       map[uint64]usageDetailLocation
	detailIndexTombstones int
	nextDetailID          uint64
	authDetailIDs         map[string][]uint64
	requestDetailIDs      map[uint16][]uint64
	stringPool            map[string]internEntry
	lastPrunedMinute      int64
	legacyHourBuckets     map[legacyHourKey]*legacyHourStats
	// The sparse attempt index already excludes deleted attempts from
	// delivery counts. Keep the other deletion times only until compaction.
	removedDeliveries []time.Time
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
		// Page boundaries belong to this store, including across process restarts.
		queryGeneration:   rand.Uint64(),
		apis:              make(map[string]*apiStats),
		auths:             make(map[string]*authStats),
		models:            make(map[string]*aggregateStats),
		sources:           make(map[string]*aggregateStats),
		requestsByDay:     make(map[string]int64),
		requestsByHour:    make(map[int]int64),
		tokensByDay:       make(map[string]int64),
		tokensByHour:      make(map[int]int64),
		tokenRowsByDay:    make(map[string]int64),
		tokenRowsByHour:   make(map[int]int64),
		minuteBuckets:     make(map[int64]*usageAggregateBucket),
		hourBuckets:       make(map[int64]*usageAggregateBucket),
		dayBuckets:        make(map[int64]*usageAggregateBucket),
		legacyHourBuckets: make(map[legacyHourKey]*legacyHourStats),
		authDetailIDs:     make(map[string][]uint64),
		detailLocations:   make(map[uint64]usageDetailLocation),
		stringPool:        make(map[string]internEntry),
	}
	if async {
		statistics.batch = newUsageBatcher(statistics)
	}
	return statistics
}

func (s *RequestStatistics) markChangedLocked() {
	s.changeCount++
}
