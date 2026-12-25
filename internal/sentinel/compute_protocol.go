package sentinel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcompat"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcontract"
)

const ComputeProtocol = 1
const sentinelBrowserRegionCapability = "browser-region-v1"
const sentinelComputeMaxBody = 32 << 20

// WireEnvironment is a data-only snapshot; no transport or credentials cross RPC.
type WireEnvironment struct {
	Locale                *browserprofile.Locale             `json:"locale,omitempty"`
	Persona               browserprofile.Persona             `json:"persona"`
	BrowserEnvironment    browserprofile.EnvironmentIdentity `json:"browser_environment"`
	DeviceID              string                             `json:"device_id"`
	PageStartedAt         time.Time                          `json:"page_started_at"`
	ScriptSources         []string                           `json:"script_sources"`
	Location              string                             `json:"location"`
	LocalStorageKeys      []string                           `json:"local_storage_keys,omitempty"`
	Timezone              string                             `json:"timezone,omitempty"`
	TimezoneOffsetMinutes int                                `json:"timezone_offset_minutes"`
}

func ComputeEnvironment(env ConversationTurnstileEnvironment) WireEnvironment {
	return WireEnvironment{Locale: env.Locale, Persona: env.Persona, BrowserEnvironment: env.BrowserEnvironment, DeviceID: env.DeviceID, PageStartedAt: env.PageStartedAt, ScriptSources: append([]string{}, env.ScriptSources...), Location: env.Location, LocalStorageKeys: append([]string{}, env.LocalStorageKeys...), Timezone: env.Timezone, TimezoneOffsetMinutes: env.TimezoneOffsetMinutes}
}

func (env WireEnvironment) native(policy *sentinelcompat.Policy) ConversationTurnstileEnvironment {
	return ConversationTurnstileEnvironment{Locale: env.Locale, Persona: env.Persona, BrowserEnvironment: env.BrowserEnvironment, DeviceID: env.DeviceID, PageStartedAt: env.PageStartedAt, ScriptSources: env.ScriptSources, Location: env.Location, LocalStorageKeys: env.LocalStorageKeys, Compatibility: policy, Timezone: env.Timezone, TimezoneOffsetMinutes: env.TimezoneOffsetMinutes}
}

type ComputeInput struct {
	Format               string          `json:"format"`
	Environment          WireEnvironment `json:"environment"`
	DataBuild            string          `json:"data_build,omitempty"`
	GeneratorSID         string          `json:"generator_sid,omitempty"`
	Flow                 string          `json:"flow"`
	Clock                time.Time       `json:"clock"`
	SDKURL               string          `json:"sdk_url"`
	SDKSHA256            string          `json:"sdk_sha256"`
	SDKIntegrityRequired bool            `json:"sdk_integrity_required"`
}

func (in ComputeInput) normalized() (ComputeInput, error) {
	if in.SDKURL == "" {
		resource := DefaultConversationSentinelSDKResource()
		in.SDKURL = resource.URL
		in.SDKSHA256 = resource.SHA256
		in.SDKIntegrityRequired = true
	}
	u, err := url.Parse(in.SDKURL)
	if err != nil {
		return in, computeError("invalid_input", false, err)
	}
	if !u.IsAbs() {
		base, _ := url.Parse("https://chatgpt.com/")
		u = base.ResolveReference(u)
	}
	if validateSentinelSDKURL(u) != nil {
		return in, computeError("invalid_input", false, nil)
	}
	in.SDKURL = u.String()
	hashes, err := normalizeSentinelHashes(in.SDKSHA256)
	if err != nil {
		return in, computeError("invalid_input", false, err)
	}
	in.SDKSHA256 = strings.Join(hashes, " ")
	return in, nil
}

func (in ComputeInput) validate() error {
	if in.Environment.Locale != nil {
		normalized, err := in.Environment.Locale.Normalized()
		if err != nil || normalized != *in.Environment.Locale {
			return computeError("invalid_input", false, nil)
		}
	}
	if in.Format != "conversation" && in.Format != "auth" {
		return computeError("invalid_input", false, nil)
	}
	if len(in.Environment.DeviceID) == 0 || len(in.Environment.DeviceID) > 256 || len(in.GeneratorSID) > 256 || len(in.Flow) > 128 || len(in.DataBuild) > 4096 || in.Clock.IsZero() {
		return computeError("invalid_input", false, nil)
	}
	entry, ok := browserprofile.Lookup(in.Environment.Persona)
	if !ok || entry.Persona != in.Environment.Persona {
		return computeError("unsupported_profile", true, nil)
	}
	if _, ok = browserprofile.Slot(in.Environment.Persona, in.Environment.BrowserEnvironment); !ok {
		return computeError("unsupported_profile", true, nil)
	}
	if len(in.Environment.ScriptSources) > 256 || len(in.Environment.LocalStorageKeys) > 256 || len(in.Environment.Location) > 4096 {
		return computeError("invalid_input", false, nil)
	}
	if _, err := in.Environment.native(nil).browserTimezone(); err != nil {
		return computeError("invalid_input", false, err)
	}
	for _, values := range [][]string{in.Environment.ScriptSources, in.Environment.LocalStorageKeys} {
		for _, v := range values {
			if len(v) > 4096 {
				return computeError("invalid_input", false, nil)
			}
		}
	}
	if in.SDKURL != "" {
		u, err := url.Parse(in.SDKURL)
		if err != nil || validateSentinelSDKURL(u) != nil {
			return computeError("invalid_input", false, nil)
		}
	}
	if _, err := normalizeSentinelHashes(in.SDKSHA256); err != nil {
		return computeError("invalid_input", false, nil)
	}
	return nil
}

type Challenge struct {
	Token             string `json:"token,omitempty"`
	ProofRequired     bool   `json:"proof_required"`
	ProofSeed         string `json:"proof_seed,omitempty"`
	ProofDifficulty   string `json:"proof_difficulty,omitempty"`
	TurnstileRequired bool   `json:"turnstile_required"`
	TurnstileDX       string `json:"turnstile_dx,omitempty"`
	ObserverRequired  bool   `json:"observer_required"`
	CollectorDX       string `json:"collector_dx,omitempty"`
	SnapshotDX        string `json:"snapshot_dx,omitempty"`
}

// ComputeChallenge whitelists protocol inputs instead of forwarding upstream response bodies.
func ComputeChallenge(raw map[string]any, observer bool) Challenge {
	pow, _ := raw["proofofwork"].(map[string]any)
	so, _ := raw["so"].(map[string]any)
	tsRequired, dx := sentinelTurnstileChallenge(raw["turnstile"])
	return Challenge{stringValue(raw["token"]), boolValue(pow["required"]), stringValue(pow["seed"]), stringValue(pow["difficulty"]), tsRequired, dx, observer && boolValue(so["required"]), stringValue(so["collector_dx"]), stringValue(so["snapshot_dx"])}
}

func (c Challenge) native() map[string]any {
	return map[string]any{"token": c.Token, "proofofwork": map[string]any{"required": c.ProofRequired, "seed": c.ProofSeed, "difficulty": c.ProofDifficulty}, "turnstile": map[string]any{"required": c.TurnstileRequired, "dx": c.TurnstileDX}, "so": map[string]any{"required": c.ObserverRequired, "collector_dx": c.CollectorDX, "snapshot_dx": c.SnapshotDX}}
}

func (c Challenge) validate() error {
	if len(c.Token) > 1<<20 || len(c.ProofSeed) > 4096 || len(c.ProofDifficulty) > 128 {
		return computeError("invalid_input", false, nil)
	}
	if c.ProofRequired && (c.ProofSeed == "" || c.ProofDifficulty == "") || c.TurnstileRequired && c.TurnstileDX == "" || c.ObserverRequired && (c.CollectorDX == "" || c.SnapshotDX == "") {
		return computeError("invalid_input", false, nil)
	}
	for _, dx := range []string{c.TurnstileDX, c.CollectorDX, c.SnapshotDX} {
		if len(dx) > ((conversationTurnstileMaxBytes+2)/3)*4 {
			return computeError("invalid_input", false, nil)
		}
	}
	return nil
}

type ComputeResult struct {
	RequirementsToken string `json:"requirements_token,omitempty"`
	ProofToken        string `json:"proof_token,omitempty"`
	TurnstileToken    string `json:"turnstile_token,omitempty"`
	SnapshotToken     string `json:"snapshot_token,omitempty"`
	Engine            string `json:"engine"`
}

type sentinelComputeRequest struct {
	Version      int           `json:"version"`
	SessionID    string        `json:"session_id"`
	OperationID  string        `json:"operation_id"`
	BudgetMillis int64         `json:"budget_ms"`
	Input        *ComputeInput `json:"input,omitempty"`
	Challenge    *Challenge    `json:"challenge,omitempty"`
}

type sentinelComputeResponse struct {
	Capabilities []string              `json:"capabilities,omitempty"`
	Version      int                   `json:"version"`
	Instance     string                `json:"instance"`
	SessionID    string                `json:"session_id,omitempty"`
	Result       ComputeResult         `json:"result"`
	Rules        sentinelcompat.Config `json:"rules"`
	RulesHash    string                `json:"rules_hash"`
	SDKURL       string                `json:"sdk_url,omitempty"`
	SDKSHA256    string                `json:"sdk_sha256,omitempty"`
	Error        *ComputeError         `json:"error,omitempty"`
}

// ComputeError is infrastructure-local, never an upstream credential status.
type ComputeError struct {
	Code      string `json:"code"`
	Retryable bool   `json:"retryable"`
	Err       error  `json:"-"`
}

func (e *ComputeError) Error() string        { return "Sentinel computation failed: " + e.Code }
func (e *ComputeError) Unwrap() error        { return e.Err }
func (e *ComputeError) SkipAuthResult() bool { return true }
func (e *ComputeError) RetryOtherAuth() bool { return false }
func (e *ComputeError) StatusCode() int      { return 503 }
func (e *ComputeError) Is(target error) bool { return target == sentinelcontract.ErrComputeUnavailable }

func computeError(code string, retryable bool, err error) *ComputeError {
	return &ComputeError{code, retryable, err}
}
func classifyComputeError(err error) *ComputeError {
	var known *ComputeError
	if errors.As(err, &known) {
		return known
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return computeError("budget_exhausted", true, err)
	}
	var compat *CompatibilityError
	if errors.As(err, &compat) {
		return computeError("compatibility", true, err)
	}
	var runtime *RuntimeError
	if errors.As(err, &runtime) {
		return computeError("sdk_unavailable", true, err)
	}
	var fatal conversationTurnstileFatalError
	if errors.As(err, &fatal) {
		return computeError("safety_limit", false, err)
	}
	return computeError("invalid_input", false, err)
}

// ComputeHooks stay local and are not part of the portable wire contract.
type ComputeHooks struct {
	Reader  io.Reader
	Now     func() time.Time
	Fetcher SDKFetcher
}

func (in ComputeInput) String() string {
	return fmt.Sprintf("SentinelComputeInput(format=%s)", in.Format)
}
