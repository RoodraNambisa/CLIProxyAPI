package chatgptweb

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/fastschema/qjs"
)

func (manager *SentinelRuntimeManager) latestSourceForURL(sourceURL string, expectedHashes []string) *sentinelSourceCacheEntry {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	for element := manager.sourceLRU.Front(); element != nil; element = element.Next() {
		entry := element.Value.(*sentinelSourceCacheEntry)
		if entry.url != sourceURL || !sentinelHashAllowed(entry.hash, expectedHashes) {
			continue
		}
		if manager.now().Sub(entry.fetchedAt) > sentinelSDKSourceTTL {
			continue
		}
		manager.sourceLRU.MoveToFront(element)
		return entry
	}
	return nil
}

func (manager *SentinelRuntimeManager) latestSourceForGeneration(sourceURL string, expectedHashes []string, generation uint64) (*sentinelSourceCacheEntry, error) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if !manager.generationActiveLocked(generation) {
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK source belongs to a stale runtime generation"))
	}
	for element := manager.sourceLRU.Front(); element != nil; element = element.Next() {
		entry := element.Value.(*sentinelSourceCacheEntry)
		if entry.generation != generation || entry.url != sourceURL || !sentinelHashAllowed(entry.hash, expectedHashes) {
			continue
		}
		if manager.now().Sub(entry.fetchedAt) > sentinelSDKSourceTTL {
			continue
		}
		manager.sourceLRU.MoveToFront(element)
		return entry, nil
	}
	return nil, nil
}

func (manager *SentinelRuntimeManager) sourceForTask(ctx context.Context, request SentinelSDKRequest) (*sentinelSourceCacheEntry, error) {
	return manager.source(ctx, request)
}

func (manager *SentinelRuntimeManager) source(ctx context.Context, request SentinelSDKRequest) (*sentinelSourceCacheEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sourceURL, version, err := resolveSentinelSDKRequestSource(request)
	if err != nil {
		return nil, err
	}
	expectedHashes, err := expectedSentinelHashes(request)
	if err != nil {
		return nil, err
	}
	if cached := manager.latestSourceForURL(sourceURL, expectedHashes); cached != nil {
		return cached, nil
	}
	if request.Fetcher == nil {
		return nil, errors.New("Sentinel SDK fetcher is unavailable")
	}
	transportKey := strings.TrimSpace(request.TransportKey)
	if transportKey == "" {
		transportKey = "default"
	}
	circuitKey := sourceURL + "\x00" + strings.Join(expectedHashes, ",") + "\x00" + transportKey
	if retryAfter, open := manager.sourceCircuitRetryAfter(circuitKey); open {
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", retryAfter, errors.New("Sentinel SDK source circuit breaker is open"))
	}
	manager.mu.Lock()
	if (!manager.config.Enabled && !manager.clearWhenIdle) || manager.closed || manager.sourceContext == nil {
		manager.mu.Unlock()
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK runtime is unavailable"))
	}
	generation := manager.cacheGeneration
	sourceContext := manager.sourceContext
	manager.mu.Unlock()
	flightKey := circuitKey + "\x00" + strconv.FormatUint(generation, 10)
	flight, leader, err := manager.beginSourceFlight(flightKey, sourceContext)
	if err != nil {
		return nil, err
	}
	defer manager.releaseSourceWaiter(flight)
	if leader {
		go manager.runSourceFlight(
			flightKey,
			flight,
			generation,
			request,
			sourceURL,
			version,
			expectedHashes,
			circuitKey,
		)
	}
	select {
	case <-flight.done:
		err = flight.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		var runtimeErr *SentinelRuntimeError
		if !errors.As(err, &runtimeErr) {
			manager.recordError(generation, "sentinel_sdk_download_failed")
		}
		return nil, err
	}
	if flight.entry == nil {
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK source flight returned no source"))
	}
	if flight.entry.generation != generation {
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK source flight returned a stale generation"))
	}
	if err = manager.requireGeneration(generation); err != nil {
		return nil, err
	}
	return flight.entry, nil
}

func (manager *SentinelRuntimeManager) beginSourceFlight(key string, sourceContext context.Context) (*sentinelSourceFlight, bool, error) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.closed || (!manager.config.Enabled && !manager.clearWhenIdle) {
		return nil, false, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK runtime is disabled"))
	}
	waiterLimit := sentinelSDKCombinedLimit(manager.workerLimit, manager.config.QueueSize, sentinelSDKSourceWaiterMax)
	if manager.sourceWaiters >= waiterLimit {
		return nil, false, newSentinelRuntimeError("sentinel_sdk_busy", time.Second, errors.New("Sentinel SDK source waiters are full"))
	}
	if flight := manager.sourceFlights[key]; flight != nil {
		flight.waiters++
		manager.sourceWaiters++
		return flight, false, nil
	}
	fetchLimit := sentinelSDKCombinedLimit(manager.workerLimit, manager.config.QueueSize, sentinelSDKSourceFetchMax)
	if manager.sourcePending >= fetchLimit {
		return nil, false, newSentinelRuntimeError("sentinel_sdk_busy", time.Second, errors.New("Sentinel SDK source queue is full"))
	}
	flightContext, cancelFlight := context.WithCancel(sourceContext)
	flight := &sentinelSourceFlight{
		key:     key,
		done:    make(chan struct{}),
		ctx:     flightContext,
		cancel:  cancelFlight,
		waiters: 1,
	}
	manager.sourceFlights[key] = flight
	manager.sourcePending++
	manager.sourceWaiters++
	return flight, true, nil
}

func sentinelSDKCombinedLimit(workers, queueSize, maximum int) int {
	if maximum < 1 {
		return 1
	}
	if workers >= maximum || queueSize >= maximum-workers {
		return maximum
	}
	combined := workers + queueSize
	if combined < 1 {
		return 1
	}
	return combined
}

func (manager *SentinelRuntimeManager) releaseSourceWaiter(flight *sentinelSourceFlight) {
	var cancelFlight context.CancelFunc
	manager.mu.Lock()
	if manager.sourceWaiters > 0 {
		manager.sourceWaiters--
	}
	if flight != nil && flight.waiters > 0 {
		flight.waiters--
		if flight.waiters == 0 && !flight.completed {
			if manager.sourceFlights[flight.key] == flight {
				delete(manager.sourceFlights, flight.key)
			}
			cancelFlight = flight.cancel
		}
	}
	workersToClose := manager.finishDrainLocked()
	manager.mu.Unlock()
	if cancelFlight != nil {
		cancelFlight()
	}
	closeSentinelQJSWorkers(workersToClose)
}

func (manager *SentinelRuntimeManager) completeSourceFlight(key string, flight *sentinelSourceFlight, entry *sentinelSourceCacheEntry, err error) {
	var cancelFlight context.CancelFunc
	manager.mu.Lock()
	flight.completed = true
	flight.entry = entry
	flight.err = err
	cancelFlight = flight.cancel
	flight.cancel = nil
	if manager.sourceFlights[key] == flight {
		delete(manager.sourceFlights, key)
	}
	if manager.sourcePending > 0 {
		manager.sourcePending--
	}
	close(flight.done)
	workersToClose := manager.finishDrainLocked()
	manager.mu.Unlock()
	if cancelFlight != nil {
		cancelFlight()
	}
	closeSentinelQJSWorkers(workersToClose)
}

func (manager *SentinelRuntimeManager) runSourceFlight(
	flightKey string,
	flight *sentinelSourceFlight,
	generation uint64,
	request SentinelSDKRequest,
	sourceURL string,
	version string,
	expectedHashes []string,
	circuitKey string,
) {
	entry, err := manager.fetchSource(
		flight.ctx,
		generation,
		request,
		sourceURL,
		version,
		expectedHashes,
		circuitKey,
	)
	manager.completeSourceFlight(flightKey, flight, entry, err)
}

func (manager *SentinelRuntimeManager) fetchSource(
	fetchCtx context.Context,
	generation uint64,
	request SentinelSDKRequest,
	sourceURL string,
	version string,
	expectedHashes []string,
	circuitKey string,
) (*sentinelSourceCacheEntry, error) {
	if cached, cacheErr := manager.latestSourceForGeneration(sourceURL, expectedHashes, generation); cacheErr != nil {
		return nil, cacheErr
	} else if cached != nil {
		return cached, nil
	}
	if retryAfter, open := manager.sourceCircuitRetryAfter(circuitKey); open {
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", retryAfter, errors.New("Sentinel SDK source circuit breaker is open"))
	}
	// The fetch is shared by all waiters and has no total deadline. Its context
	// is canceled only when the runtime generation changes or no waiters remain.
	fail := func(fetchErr error) (*sentinelSourceCacheEntry, error) {
		return nil, manager.recordSourceFailure(generation, circuitKey, fetchErr)
	}
	source, contentType, finalURL, fetchErr := request.Fetcher(fetchCtx, sourceURL, sentinelSDKMaxSourceBytes)
	if fetchErr != nil {
		if fetchCtx.Err() != nil && (errors.Is(fetchErr, context.Canceled) || errors.Is(fetchErr, context.DeadlineExceeded)) {
			return nil, fetchCtx.Err()
		}
		return fail(fmt.Errorf("fetch Sentinel SDK: %w", fetchErr))
	}
	if fetchErr = fetchCtx.Err(); fetchErr != nil {
		return nil, fetchErr
	}
	parsedFinalURL, parseFinalErr := url.Parse(strings.TrimSpace(finalURL))
	if parseFinalErr != nil || validateSentinelSDKURL(parsedFinalURL) != nil {
		return fail(errors.New("Sentinel SDK final URL is not trusted"))
	}
	parsedSourceURL, parseSourceErr := url.Parse(sourceURL)
	if parseSourceErr != nil || sentinelSDKVersionFromPath(parsedSourceURL.EscapedPath()) != sentinelSDKVersionFromPath(parsedFinalURL.EscapedPath()) {
		return fail(errors.New("Sentinel SDK redirect changed the requested version"))
	}
	if len(source) == 0 || len(source) > sentinelSDKMaxSourceBytes {
		return fail(errors.New("Sentinel SDK source size is invalid"))
	}
	if !validSentinelSDKContentType(contentType) {
		return fail(errors.New("Sentinel SDK content type is invalid"))
	}
	digest := sha256.Sum256(source)
	hash := hex.EncodeToString(digest[:])
	if !sentinelHashAllowed(hash, expectedHashes) {
		return fail(errors.New("Sentinel SDK SHA-256 mismatch"))
	}
	if _, known := manager.resolveSDKAdapter(hash, source); !known {
		return fail(errors.New("Sentinel SDK source has no compatible export adapter"))
	}
	entry := &sentinelSourceCacheEntry{
		key:        sourceURL + "\x00" + hash,
		url:        sourceURL,
		version:    version,
		hash:       hash,
		source:     append([]byte(nil), source...),
		fetchedAt:  manager.now(),
		generation: generation,
	}
	manager.mu.Lock()
	if !manager.generationActiveLocked(generation) {
		manager.mu.Unlock()
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK source belongs to a stale runtime generation"))
	}
	manager.putSourceLocked(entry)
	delete(manager.sourceCircuits, circuitKey)
	manager.latestVersion = version
	manager.latestHash = hash
	manager.lastError = ""
	manager.mu.Unlock()
	return entry, nil
}

func (manager *SentinelRuntimeManager) bytecode(ctx context.Context, source *sentinelSourceCacheEntry, priority sentinelTaskPriority) ([]byte, error) {
	return manager.bytecodeWithLease(ctx, source, priority, nil)
}

func (manager *SentinelRuntimeManager) bytecodeWithLease(
	ctx context.Context,
	source *sentinelSourceCacheEntry,
	priority sentinelTaskPriority,
	reservedLease *sentinelRuntimeLease,
) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if source == nil {
		return nil, errors.New("Sentinel SDK source is unavailable")
	}
	if err := manager.requireGeneration(source.generation); err != nil {
		return nil, err
	}
	adapter, known := manager.resolveSDKAdapter(source.hash, source.source)
	if !known {
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK source has no compatible export adapter"))
	}
	key := source.hash + ":" + adapter.version
	return manager.bytecodeFlight(ctx, source, priority, reservedLease, key, adapter)
}

func (manager *SentinelRuntimeManager) bytecodeFlight(ctx context.Context, source *sentinelSourceCacheEntry, priority sentinelTaskPriority, lease *sentinelRuntimeLease, key string, adapter sentinelSDKAdapter) ([]byte, error) {
	for {
		manager.mu.Lock()
		if !manager.generationActiveLocked(source.generation) {
			manager.mu.Unlock()
			return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK source belongs to a stale runtime generation"))
		}
		if element := manager.bytecodeCache[key]; element != nil {
			manager.bytecodeLRU.MoveToFront(element)
			entry := element.Value.(*sentinelBytecodeCacheEntry)
			manager.mu.Unlock()
			return entry.bytecode, nil
		}
		generation := source.generation
		flightKey := key + "\x00" + strconv.FormatUint(generation, 10)
		// A speculative precompile must never make a live request wait behind its
		// lower-priority flight. Both paths still publish to the shared cache.
		if lease == nil && priority == sentinelPriorityPrecompile {
			flightKey += "\x00precompile"
		}
		flight := manager.bytecodeFlights[flightKey]
		leader := flight == nil
		if leader {
			flight = &sentinelBytecodeFlight{done: make(chan struct{})}
			manager.bytecodeFlights[flightKey] = flight
		} else if manager.bytecodeWaiters >= manager.config.QueueSize {
			manager.mu.Unlock()
			return nil, newSentinelRuntimeError("sentinel_sdk_busy", time.Second, errors.New("Sentinel SDK bytecode waiters are full"))
		} else {
			manager.bytecodeWaiters++
		}
		manager.mu.Unlock()

		if leader {
			if lease != nil {
				bytecode, compileErr := manager.compileBytecodeWithLease(ctx, source, priority, lease, key, generation, adapter)
				manager.completeBytecodeFlight(flightKey, flight, bytecode, compileErr, ctx.Err() != nil)
			} else {
				go func() {
					bytecode, compileErr := manager.compileBytecodeWithLease(context.Background(), source, priority, nil, key, generation, adapter)
					manager.completeBytecodeFlight(flightKey, flight, bytecode, compileErr, false)
				}()
			}
		}
		select {
		case <-flight.done:
			if !leader {
				manager.releaseBytecodeWaiter()
			}
			if flight.ownerCanceled && ctx.Err() == nil {
				continue
			}
			if flight.err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				var runtimeErr *SentinelRuntimeError
				if errors.As(flight.err, &runtimeErr) {
					return nil, flight.err
				}
				manager.recordError(source.generation, "sentinel_sdk_compile_failed")
				recordSentinelCircuitForError(manager, ctx, source.generation, source.hash, flight.err)
				return nil, flight.err
			}
			return flight.bytecode, nil
		case <-ctx.Done():
			if !leader {
				manager.releaseBytecodeWaiter()
			}
			return nil, ctx.Err()
		}
	}
}

func (manager *SentinelRuntimeManager) releaseBytecodeWaiter() {
	manager.mu.Lock()
	if manager.bytecodeWaiters > 0 {
		manager.bytecodeWaiters--
	}
	workersToClose := manager.finishDrainLocked()
	manager.mu.Unlock()
	closeSentinelQJSWorkers(workersToClose)
}

func (manager *SentinelRuntimeManager) compileBytecodeWithLease(ctx context.Context, source *sentinelSourceCacheEntry, priority sentinelTaskPriority, reservedLease *sentinelRuntimeLease, key string, generation uint64, adapter sentinelSDKAdapter) ([]byte, error) {
	compileParent := context.Background()
	if reservedLease != nil {
		compileParent = ctx
	}
	compileCtx, cancel := context.WithTimeout(compileParent, sentinelSDKCompileTimeout)
	defer cancel()
	compileLease := reservedLease
	if compileLease == nil {
		var acquireErr error
		compileLease, acquireErr = manager.acquire(compileCtx, priority)
		if acquireErr != nil {
			if errors.Is(acquireErr, context.DeadlineExceeded) {
				return nil, newSentinelRuntimeError("sentinel_sdk_busy", time.Second, errors.New("Sentinel SDK compile queue timed out"))
			}
			return nil, acquireErr
		}
		defer compileLease.release()
	}
	manager.mu.Lock()
	if element := manager.bytecodeCache[key]; element != nil {
		manager.bytecodeLRU.MoveToFront(element)
		cached := element.Value.(*sentinelBytecodeCacheEntry).bytecode
		manager.mu.Unlock()
		return cached, nil
	}
	manager.mu.Unlock()
	patched, patchErr := patchSentinelSDK(source.source, adapter)
	if patchErr != nil {
		return nil, patchErr
	}
	script := "(function(){\n" + strings.Replace(sentinelSDKRuntimeSource, "/*__SENTINEL_SDK__*/", string(patched), 1) + "\n})();"
	worker, runtimeErr := compileLease.runtimeWorker(compileCtx)
	if runtimeErr != nil {
		return nil, runtimeErr
	}
	var compiled []byte
	compileErr := worker.run(compileCtx, source.generation, func(runtimeQJS *qjs.Runtime) error {
		var errCompile error
		compiled, errCompile = runtimeQJS.Compile("sentinel-sdk-runtime.js", qjs.Code(script))
		return errCompile
	})
	if compileErr != nil {
		return nil, fmt.Errorf("compile Sentinel SDK: %w", compileErr)
	}
	entry := &sentinelBytecodeCacheEntry{key: key, hash: source.hash, bytecode: append([]byte(nil), compiled...)}
	manager.mu.Lock()
	if !manager.generationActiveLocked(generation) {
		manager.mu.Unlock()
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK bytecode belongs to a stale runtime generation"))
	}
	manager.putBytecodeLocked(entry)
	manager.mu.Unlock()
	return entry.bytecode, nil
}

func (manager *SentinelRuntimeManager) completeBytecodeFlight(key string, flight *sentinelBytecodeFlight, bytecode []byte, err error, ownerCanceled bool) {
	manager.mu.Lock()
	flight.bytecode = bytecode
	flight.err = err
	flight.ownerCanceled = ownerCanceled
	delete(manager.bytecodeFlights, key)
	close(flight.done)
	workersToClose := manager.finishDrainLocked()
	manager.mu.Unlock()
	closeSentinelQJSWorkers(workersToClose)
}

func (manager *SentinelRuntimeManager) putSourceLocked(entry *sentinelSourceCacheEntry) {
	if existing := manager.sourceCache[entry.key]; existing != nil {
		manager.sourceLRU.Remove(existing)
	}
	element := manager.sourceLRU.PushFront(entry)
	manager.sourceCache[entry.key] = element
	manager.trimCachesLocked()
}

func (manager *SentinelRuntimeManager) putBytecodeLocked(entry *sentinelBytecodeCacheEntry) {
	if existing := manager.bytecodeCache[entry.key]; existing != nil {
		manager.bytecodeLRU.Remove(existing)
	}
	element := manager.bytecodeLRU.PushFront(entry)
	manager.bytecodeCache[entry.key] = element
	manager.trimCachesLocked()
}

func (manager *SentinelRuntimeManager) trimCachesLocked() {
	limit := manager.config.CacheVersions
	if limit < 1 {
		limit = 1
	}
	for manager.sourceLRU.Len() > limit {
		element := manager.sourceLRU.Back()
		entry := element.Value.(*sentinelSourceCacheEntry)
		delete(manager.sourceCache, entry.key)
		manager.sourceLRU.Remove(element)
	}
	for manager.bytecodeLRU.Len() > limit {
		element := manager.bytecodeLRU.Back()
		entry := element.Value.(*sentinelBytecodeCacheEntry)
		delete(manager.bytecodeCache, entry.key)
		manager.bytecodeLRU.Remove(element)
	}
}

func (manager *SentinelRuntimeManager) clearCachesLocked() {
	if manager.cancelSources != nil {
		manager.cancelSources()
	}
	manager.sourceContext = nil
	manager.cancelSources = nil
	if !manager.closed {
		manager.sourceContext, manager.cancelSources = context.WithCancel(context.Background())
	}
	manager.cacheGeneration++
	manager.sourceCache = make(map[string]*list.Element)
	manager.sourceLRU.Init()
	manager.bytecodeCache = make(map[string]*list.Element)
	manager.bytecodeLRU.Init()
	manager.preferred = make(map[sentinelPreferredKey]time.Time)
	manager.preferredHints = make(map[sentinelPreferredHintKey]sentinelPreferredHintEntry)
	manager.circuits = make(map[string]time.Time)
	manager.sourceCircuits = make(map[string]time.Time)
	manager.latestVersion = ""
	manager.latestHash = ""
	manager.lastError = ""
	manager.hasPreferred.Store(false)
}

func (manager *SentinelRuntimeManager) trimIdleWorkersLocked() []*sentinelQJSWorker {
	if manager == nil {
		return nil
	}
	var workers []*sentinelQJSWorker
	for manager.workerCount > manager.workerLimit && len(manager.idleWorkers) > 0 {
		index := len(manager.idleWorkers) - 1
		workers = append(workers, manager.idleWorkers[index])
		manager.idleWorkers[index] = nil
		manager.idleWorkers = manager.idleWorkers[:index]
		manager.workerCount--
	}
	return workers
}

func (manager *SentinelRuntimeManager) drainIdleWorkersLocked() []*sentinelQJSWorker {
	if manager == nil || len(manager.idleWorkers) == 0 {
		return nil
	}
	workers := manager.idleWorkers
	manager.idleWorkers = nil
	manager.workerCount -= len(workers)
	if manager.workerCount < 0 {
		manager.workerCount = 0
	}
	return workers
}

func closeSentinelQJSWorkers(workers []*sentinelQJSWorker) {
	for _, worker := range workers {
		if worker != nil {
			worker.close()
		}
	}
}
