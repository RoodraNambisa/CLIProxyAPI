package chatgptweb

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/url"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

func validSentinelSDKContentType(value string) bool {
	mediaType, _, err := mime.ParseMediaType(strings.TrimSpace(value))
	if err != nil {
		return false
	}
	switch strings.ToLower(mediaType) {
	case "application/javascript", "text/javascript", "application/x-javascript":
		return true
	default:
		return false
	}
}

func normalizeSentinelHash(value string) string {
	value = strings.TrimSpace(value)
	if len(value) >= len("sha256-") && strings.EqualFold(value[:len("sha256-")], "sha256-") {
		value = value[len("sha256-"):]
	}
	if decoded, err := base64.StdEncoding.DecodeString(value); err == nil && len(decoded) == sha256.Size {
		return hex.EncodeToString(decoded)
	}
	value = strings.ToLower(value)
	if len(value) != sha256.Size*2 {
		return ""
	}
	if _, err := hex.DecodeString(value); err != nil {
		return ""
	}
	return value
}

func normalizeSentinelHashes(value string) ([]string, error) {
	fields := strings.Fields(value)
	if len(fields) == 0 {
		return nil, nil
	}
	hashes := make([]string, 0, len(fields))
	seen := make(map[string]struct{}, len(fields))
	for _, field := range fields {
		hash := normalizeSentinelHash(field)
		if hash == "" {
			return nil, errors.New("Sentinel SDK SHA-256 is invalid")
		}
		if _, exists := seen[hash]; exists {
			continue
		}
		seen[hash] = struct{}{}
		hashes = append(hashes, hash)
	}
	sort.Strings(hashes)
	return hashes, nil
}

func expectedSentinelHashes(request SentinelSDKRequest) ([]string, error) {
	hashes, err := normalizeSentinelHashes(request.ExpectedSHA256)
	if err != nil {
		return nil, err
	}
	if request.IntegrityRequired && len(hashes) == 0 {
		return nil, errors.New("Sentinel SDK integrity does not include a supported SHA-256 digest")
	}
	return hashes, nil
}

func sentinelHashAllowed(hash string, expected []string) bool {
	if len(expected) == 0 {
		return true
	}
	for _, candidate := range expected {
		if candidate == hash {
			return true
		}
	}
	return false
}

func (manager *SentinelRuntimeManager) resolveSDKAdapter(hash string, source []byte) (sentinelSDKAdapter, bool) {
	if manager == nil || manager.adapterResolver == nil {
		return sentinelSDKAdapter{}, false
	}
	return manager.adapterResolver(hash, source)
}

func resolveSentinelSDKSource(baseURL string, sources []string) (string, string, error) {
	base, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || base == nil || base.Scheme == "" || base.Host == "" {
		base, _ = url.Parse("https://chatgpt.com")
	}
	candidates := make([]*url.URL, 0, len(sources)+1)
	for _, source := range sources {
		parsed, parseErr := url.Parse(strings.TrimSpace(source))
		if parseErr != nil || parsed == nil {
			continue
		}
		parsed = base.ResolveReference(parsed)
		path := strings.ToLower(parsed.EscapedPath())
		if strings.HasSuffix(path, "/sdk.js") && strings.Contains(path, "/sentinel/") {
			candidates = append(candidates, parsed)
		}
	}
	for _, candidate := range candidates {
		if err := validateSentinelSDKURL(candidate); err != nil {
			continue
		}
		candidate.Fragment = ""
		version := sentinelSDKVersionFromPath(candidate.EscapedPath())
		return candidate.String(), version, nil
	}
	return "", "", errors.New("Sentinel SDK URL is not trusted")
}

func resolveSentinelSDKRequestSource(request SentinelSDKRequest) (string, string, error) {
	sources := request.ScriptSources
	if sdkURL := strings.TrimSpace(request.SDKURL); sdkURL != "" {
		sources = make([]string, 0, len(request.ScriptSources)+1)
		sources = append(sources, sdkURL)
		sources = append(sources, request.ScriptSources...)
	}
	return resolveSentinelSDKSource(request.BaseURL, sources)
}

func validateSentinelSDKURL(value *url.URL) error {
	if value == nil || !strings.EqualFold(value.Scheme, "https") || value.User != nil {
		return errors.New("Sentinel SDK URL must use HTTPS")
	}
	if value.ForceQuery || value.RawQuery != "" || value.Fragment != "" || value.RawFragment != "" {
		return errors.New("Sentinel SDK URL must not contain a query or fragment")
	}
	if port := value.Port(); port != "" && port != "443" {
		return errors.New("Sentinel SDK URL must use the default HTTPS port")
	}
	host := strings.ToLower(value.Hostname())
	if host != "sentinel.openai.com" && host != "chatgpt.com" {
		return errors.New("Sentinel SDK host is not trusted")
	}
	version, backendAPI := conversationSentinelSDKVersionFromPath(value.EscapedPath())
	if version == "" || backendAPI && host != "chatgpt.com" {
		return errors.New("Sentinel SDK path is not trusted")
	}
	return nil
}

func sentinelSDKVersionFromPath(path string) string {
	version, _ := conversationSentinelSDKVersionFromPath(path)
	return version
}

func patchSentinelSDK(source []byte, adapter sentinelSDKAdapter) ([]byte, error) {
	if adapter.version == "" || adapter.marker == "" || adapter.injection == "" {
		return nil, errors.New("Sentinel SDK export adapter is invalid")
	}
	if strings.Count(string(source), adapter.marker) != 1 {
		return nil, errors.New("Sentinel SDK export adapter does not match this SDK hash")
	}
	patched := strings.Replace(
		string(source),
		adapter.marker,
		adapter.injection+adapter.marker,
		1,
	)
	return []byte(patched), nil
}

func (manager *SentinelRuntimeManager) runtimeBootstrap(request SentinelSDKRequest, source *sentinelSourceCacheEntry) (string, error) {
	zone, errZone := request.Environment.browserTimezone()
	if errZone != nil {
		return "", errZone
	}
	persona := browserprofile.CanonicalPersona(request.Environment.Persona)
	profileEnvironment := request.Environment
	if strings.TrimSpace(profileEnvironment.DeviceID) == "" {
		profileEnvironment.DeviceID = strings.TrimSpace(request.DeviceID)
	}
	effectiveDeviceID := strings.TrimSpace(profileEnvironment.DeviceID)
	profile := resolveSentinelBrowserProfile(profileEnvironment)
	pageStartedAt := request.Environment.PageStartedAt
	if pageStartedAt.IsZero() {
		pageStartedAt = time.Now()
		if manager != nil && manager.now != nil {
			pageStartedAt = manager.now()
		}
	}
	randomBytes := make([]byte, sentinelSDKRandomBytes)
	reader := manager.random
	if reader == nil {
		reader = rand.Reader
	}
	if _, err := io.ReadFull(reader, randomBytes); err != nil {
		return "", fmt.Errorf("read Sentinel SDK random pool: %w", err)
	}
	browserLanguage, languages := request.Environment.browserLanguage()
	payload, err := json.Marshal(map[string]any{
		"compatibility_properties": request.Environment.Compatibility.Properties(),
		"sdk_url":                  source.url,
		"location":                 strings.TrimSpace(request.Environment.Location),
		"device_id":                effectiveDeviceID,
		"user_agent":               persona.UserAgent,
		"language":                 browserLanguage,
		"languages":                languages,
		"platform":                 persona.Platform,
		"hardware_concurrency":     profile.hardwareConcurrency,
		"screen_width":             profile.screenWidth,
		"screen_height":            profile.screenHeight,
		"screen_avail_left":        profile.availLeft,
		"screen_avail_top":         profile.availTop,
		"screen_avail_width":       profile.availWidth,
		"screen_avail_height":      profile.availHeight,
		"screen_color_depth":       profile.colorDepth,
		"inner_width":              profile.innerWidth,
		"inner_height":             profile.innerHeight,
		"outer_width":              profile.outerWidth,
		"outer_height":             profile.outerHeight,
		"device_pixel_ratio":       profile.devicePixelRatio,
		"device_memory":            profile.deviceMemory,
		"max_touch_points":         profile.maxTouchPoints,
		"js_heap_size_limit":       profile.jsHeapSizeLimit,
		"webgl_vendor":             profile.webGLVendor,
		"webgl_renderer":           profile.webGLRenderer,
		"fingerprint_version":      profile.version,
		"fingerprint_catalog":      profile.catalogID,
		"fingerprint_slot":         profile.slot,
		"page_started_at_ms":       float64(pageStartedAt.UnixNano()) / float64(time.Millisecond),
		"timezone":                 zone.Name,
		"timezone_offset_minutes":  zone.OffsetMinutes,
		"timezone_display_name":    zone.DisplayName(),
		"random_b64":               base64.StdEncoding.EncodeToString(randomBytes),
		"script_sources":           append([]string(nil), request.Environment.ScriptSources...),
		"local_storage_keys":       append([]string(nil), request.Environment.LocalStorageKeys...),
	})
	if err != nil {
		return "", fmt.Errorf("encode Sentinel SDK environment: %w", err)
	}
	return string(payload), nil
}

// SolveTurnstile keeps the Go VM on the hot path and uses the SDK only for a
// typed compatibility failure or a temporary sdk_preferred cache hit.
func (manager *SentinelRuntimeManager) SolveTurnstile(
	ctx context.Context,
	goRequest ConversationTurnstileSolveRequest,
	sdkRequest SentinelSDKRequest,
	observer *SentinelObserver,
) (string, error) {
	sdkRequest.Environment.Compatibility = goRequest.Environment.Compatibility
	if goRequest.Environment.Compatibility != nil && manager != nil {
		usage := &atomic.Bool{}
		goRequest.Environment.compatibilityUsage = usage
		defer manager.recordCompatibilityUse(usage)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if manager == nil {
		return BuildConversationTurnstileTokenWithEnvironment(
			ctx, goRequest.DX, goRequest.RequirementsToken, goRequest.Environment, goRequest.Reader, goRequest.Now,
		)
	}
	if manager.closedFlag.Load() || (!manager.enabled.Load() && observer == nil) {
		return BuildConversationTurnstileTokenWithEnvironment(
			ctx, goRequest.DX, goRequest.RequirementsToken, goRequest.Environment, goRequest.Reader, goRequest.Now,
		)
	}
	manager.mu.Lock()
	generation := manager.cacheGeneration
	manager.mu.Unlock()
	sdkFallbackAllowed := manager.enabled.Load()
	if observer != nil {
		sdkFallbackAllowed = observer.sdkFallbackAllowed
	}

	var prepared *conversationTurnstilePreparedProgram
	if sdkFallbackAllowed && manager.hasActivePreferred() {
		signature, candidate, exactHint := manager.preferredChallengeSignature(SentinelProgramTurnstile, goRequest.DX, goRequest.RequirementsToken, goRequest.Environment.Compatibility.Version())
		if exactHint && !candidate {
			signature = ""
		}
		if !exactHint {
			var signatureErr error
			prepared, signature, signatureErr = prepareConversationSentinelProgramSignature(ctx, goRequest.DX, goRequest.RequirementsToken)
			if signatureErr != nil {
				signature = ""
			}
		}
		if signature != "" {
			preferred := false
			sourceURL, _, resolveErr := resolveSentinelSDKRequestSource(sdkRequest)
			if resolveErr == nil {
				expectedHashes, hashErr := expectedSentinelHashes(sdkRequest)
				if hashErr == nil {
					if cached := manager.latestSourceForURL(sourceURL, expectedHashes); cached != nil {
						preferred = manager.isPreferred(cached.hash, SentinelProgramTurnstile, signature, goRequest.Environment.Compatibility.Version())
						if preferred {
							return manager.solveTurnstileWithSDK(ctx, sdkRequest, cached, signature, sentinelSDKPreferredHit, observer, goRequest.DX, goRequest.RequirementsToken)
						}
					}
				}
			}
			if !preferred {
				manager.cacheChallengeSignature(generation, SentinelProgramTurnstile, signature, goRequest.DX, goRequest.RequirementsToken, false, goRequest.Environment.Compatibility.Version())
			}
		}
	}

	var token string
	var err error
	if prepared != nil {
		token, err = solvePreparedConversationTurnstile(ctx, prepared, goRequest)
	} else {
		token, err = (GoConversationTurnstileSolver{}).Solve(ctx, goRequest)
	}
	if err == nil {
		return token, nil
	}
	var compatibility *SentinelCompatibilityError
	if !errors.As(err, &compatibility) {
		return "", err
	}
	manager.recordCompatibility(generation, compatibility)
	baseSignature := compatibility.OpcodeSignature
	if baseSignature == "" {
		var signatureErr error
		if prepared != nil {
			baseSignature, signatureErr = conversationSentinelProgramSignature(ctx, prepared.program)
		} else {
			baseSignature, signatureErr = conversationSentinelProgramSignatureForDX(ctx, goRequest.DX, goRequest.RequirementsToken)
		}
		if signatureErr != nil {
			baseSignature = ""
		}
	}
	return manager.solveTurnstileWithSDK(ctx, sdkRequest, nil, baseSignature, sentinelSDKCompatibilityFallback, observer, goRequest.DX, goRequest.RequirementsToken)
}

func (manager *SentinelRuntimeManager) solveTurnstileWithSDK(
	ctx context.Context,
	request SentinelSDKRequest,
	source *sentinelSourceCacheEntry,
	signature string,
	reason sentinelSDKTurnstileReason,
	observer *SentinelObserver,
	dx string,
	requirementsToken string,
) (string, error) {
	var finishTask func()
	if observer == nil {
		var err error
		finishTask, err = manager.beginSDKTask()
		if err != nil {
			return "", err
		}
		defer finishTask()
	}
	if observer != nil {
		if token, err := observer.solveTurnstile(ctx); err == nil {
			observer.mu.Lock()
			hash := ""
			generation := uint64(0)
			if observer.source != nil {
				hash = observer.source.hash
				generation = observer.source.generation
			}
			observer.mu.Unlock()
			if signature != "" {
				manager.markPreferredForChallenge(generation, hash, SentinelProgramTurnstile, signature, dx, requirementsToken, request.Environment.Compatibility.Version())
			}
			manager.recordSDKTurnstileSuccess(generation, reason)
			return token, nil
		} else {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return "", err
			}
			observer.mu.Lock()
			hasObserverRuntime := observer.goVM != nil || observer.instance != nil || observer.lease != nil
			hash := ""
			generation := uint64(0)
			if observer.source != nil {
				hash = observer.source.hash
				generation = observer.source.generation
			}
			observer.mu.Unlock()
			if hasObserverRuntime {
				recordSentinelCircuitForError(manager, ctx, generation, hash, err, request.Environment.Compatibility.Version())
				var runtimeErr *SentinelRuntimeError
				if errors.As(err, &runtimeErr) {
					return "", err
				}
				return "", newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK Turnstile solve failed"))
			}
		}
		var beginErr error
		finishTask, beginErr = manager.beginSDKTask()
		if beginErr != nil {
			return "", beginErr
		}
		defer finishTask()
	}
	if source == nil {
		loadedSource, sourceErr := manager.sourceForTask(ctx, request)
		if sourceErr != nil {
			var runtimeErr *SentinelRuntimeError
			if errors.As(sourceErr, &runtimeErr) {
				return "", sourceErr
			}
			return "", newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK source is unavailable"))
		}
		source = loadedSource
	}
	if retryAfter, open := manager.circuitRetryAfter(source.hash, request.Environment.Compatibility.Version()); open {
		return "", newSentinelRuntimeError("sentinel_sdk_unavailable", retryAfter, errors.New("Sentinel SDK circuit breaker is open"))
	}
	lease, err := manager.acquire(ctx, sentinelPriorityFallback)
	if err != nil {
		return "", err
	}
	defer lease.release()
	bytecode, err := manager.bytecodeWithLease(ctx, source, sentinelPriorityFallback, lease)
	if err != nil {
		var runtimeErr *SentinelRuntimeError
		if errors.As(err, &runtimeErr) {
			return "", err
		}
		return "", newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK bytecode is unavailable"))
	}
	instance, err := manager.newSDKInstance(ctx, lease, request, source, bytecode)
	if err != nil {
		recordSentinelCircuitForError(manager, ctx, source.generation, source.hash, err, request.Environment.Compatibility.Version())
		var runtimeErr *SentinelRuntimeError
		if errors.As(err, &runtimeErr) {
			return "", err
		}
		return "", newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK runtime initialization failed"))
	}
	defer instance.close()
	token, err := instance.call(ctx, "solveTurnstile", map[string]any{
		"challenge":          request.Challenge,
		"requirements_token": request.RequirementsToken,
	})
	if err != nil {
		recordSentinelCircuitForError(manager, ctx, source.generation, source.hash, err, request.Environment.Compatibility.Version())
		return "", newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK Turnstile solve failed"))
	}
	token = strings.TrimSpace(token)
	if token == "" {
		err = errors.New("Sentinel SDK Turnstile token is empty")
		recordSentinelCircuitForError(manager, ctx, source.generation, source.hash, err, request.Environment.Compatibility.Version())
		return "", newSentinelRuntimeError("sentinel_sdk_unavailable", 0, err)
	}
	if signature != "" {
		manager.markPreferredForChallenge(source.generation, source.hash, SentinelProgramTurnstile, signature, dx, requirementsToken, request.Environment.Compatibility.Version())
	}
	manager.recordSDKTurnstileSuccess(source.generation, reason)
	return token, nil
}
