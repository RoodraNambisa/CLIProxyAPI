package codex

import (
	"regexp"
	"strconv"
	"strings"

	codexclient "github.com/router-for-me/CLIProxyAPI/v6/internal/client/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"golang.org/x/net/http/httpguts"
)

const (
	DefaultClientVersion              = codexclient.Version
	DefaultUserAgent                  = "codex_cli_rs/" + DefaultClientVersion + " (Mac OS 26.5.0; arm64) iTerm.app/3.6.10"
	DefaultOriginator                 = "codex_cli_rs"
	MinimumCompatibleUserAgentVersion = "0.144.0"
)

var codexSoftwareIdentityPattern = regexp.MustCompile(`^([A-Za-z0-9][A-Za-z0-9._-]*(?: [A-Za-z0-9][A-Za-z0-9._-]*)*)/([0-9]+\.[0-9]+\.[0-9]+(?:[-+][A-Za-z0-9.-]+)?)((?:\s.*)?)$`)

var codexVersionSuffix = regexp.MustCompile(`^[-+][A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*$`)

// SoftwareIdentity is the normalized Codex client identity sent upstream.
type SoftwareIdentity struct {
	UserAgent  string
	Originator string
	Version    string
}

type codexSoftwareVersion struct {
	major      int
	minor      int
	patch      int
	preRelease bool
}

// ResolveSoftwareIdentity validates a Codex User-Agent and upgrades only its
// version segment when it is older than the supported baseline.
func ResolveSoftwareIdentity(candidate string) SoftwareIdentity {
	return resolveSoftwareIdentityWithMinimum(candidate, generalVersionFloor)
}

// ResolveSoftwareIdentityForModel preserves the general compatibility floor while
// enforcing a newer minimum only for models whose protocol requires it.
func ResolveSoftwareIdentityForModel(candidate, model string) SoftwareIdentity {
	return resolveSoftwareIdentityWithMinimum(candidate, minimumSoftwareVersionForModel(model))
}

var (
	generalVersionFloor, _ = parseCodexSoftwareVersion(MinimumCompatibleUserAgentVersion)
	builtinVersion, _      = parseCodexSoftwareVersion(DefaultClientVersion)
)

func minimumSoftwareVersionForModel(model string) codexSoftwareVersion {
	model = strings.TrimSpace(model)
	if model == "" {
		return generalVersionFloor
	}
	return catalogVersionFloor(registry.CodexClientMinimumVersions(model))
}

func catalogVersionFloor(embedded, current string) codexSoftwareVersion {
	minimum := generalVersionFloor
	if version, ok := parseCodexSoftwareVersion(embedded); ok && version.compare(minimum) > 0 {
		minimum = version
	}
	if current != embedded {
		if version, ok := parseCodexSoftwareVersion(current); ok && version.compare(minimum) > 0 {
			minimum = version
		}
	}
	// A remote catalog can get ahead of this build. Do not invent a version
	// that the client does not implement or force repeated reconnects.
	if minimum.compare(builtinVersion) > 0 {
		return builtinVersion
	}
	return minimum
}

func resolveSoftwareIdentityWithMinimum(candidate string, minimum codexSoftwareVersion) SoftwareIdentity {
	if !httpguts.ValidHeaderFieldValue(candidate) {
		candidate = DefaultUserAgent
	}
	candidate = strings.TrimSpace(candidate)
	if candidate == "" {
		candidate = DefaultUserAgent
	}
	parsed, ok := parseCodexSoftwareIdentity(candidate)
	if !ok {
		parsed, _ = parseCodexSoftwareIdentity(DefaultUserAgent)
		return parsed
	}
	current, _ := parseCodexSoftwareVersion(parsed.Version)
	if current.compare(minimum) >= 0 {
		return parsed
	}
	oldVersion := parsed.Version
	parsed.Version = DefaultClientVersion
	suffix := codexSoftwareIdentitySuffix(candidate)
	oldTrailer := " (" + parsed.Originator + "; " + oldVersion + ")"
	if strings.HasSuffix(suffix, oldTrailer) {
		suffix = strings.TrimSuffix(suffix, oldTrailer) + " (" + parsed.Originator + "; " + parsed.Version + ")"
	}
	parsed.UserAgent = parsed.Originator + "/" + parsed.Version + suffix
	return parsed
}

func parseCodexSoftwareIdentity(userAgent string) (SoftwareIdentity, bool) {
	if !httpguts.ValidHeaderFieldValue(userAgent) {
		return SoftwareIdentity{}, false
	}
	match := codexSoftwareIdentityPattern.FindStringSubmatch(strings.TrimSpace(userAgent))
	if len(match) != 4 {
		return SoftwareIdentity{}, false
	}
	if _, ok := parseCodexSoftwareVersion(match[2]); !ok {
		return SoftwareIdentity{}, false
	}
	return SoftwareIdentity{
		UserAgent:  strings.TrimSpace(userAgent),
		Originator: match[1],
		Version:    match[2],
	}, true
}

// ValidSoftwareIdentityUserAgent validates before whitespace normalization.
func ValidSoftwareIdentityUserAgent(value string) bool {
	_, ok := parseCodexSoftwareIdentity(value)
	return ok
}

func codexSoftwareIdentitySuffix(userAgent string) string {
	match := codexSoftwareIdentityPattern.FindStringSubmatch(strings.TrimSpace(userAgent))
	if len(match) != 4 {
		return ""
	}
	return match[3]
}

func parseCodexSoftwareVersion(value string) (codexSoftwareVersion, bool) {
	core := strings.TrimSpace(value)
	preRelease := false
	if index := strings.IndexAny(core, "-+"); index >= 0 {
		if !codexVersionSuffix.MatchString(core[index:]) {
			return codexSoftwareVersion{}, false
		}
		preRelease = core[index] == '-'
		core = core[:index]
	}
	var values [3]int
	for i := range values {
		part, rest, more := strings.Cut(core, ".")
		if more != (i < 2) || part == "" || part[0] < '0' || part[0] > '9' {
			return codexSoftwareVersion{}, false
		}
		n, err := strconv.Atoi(part)
		if err != nil {
			return codexSoftwareVersion{}, false
		}
		values[i], core = n, rest
	}
	return codexSoftwareVersion{major: values[0], minor: values[1], patch: values[2], preRelease: preRelease}, true
}

func (version codexSoftwareVersion) compare(other codexSoftwareVersion) int {
	values := [][2]int{
		{version.major, other.major},
		{version.minor, other.minor},
		{version.patch, other.patch},
	}
	for _, pair := range values {
		if pair[0] < pair[1] {
			return -1
		}
		if pair[0] > pair[1] {
			return 1
		}
	}
	if version.preRelease == other.preRelease {
		return 0
	}
	if version.preRelease {
		return -1
	}
	return 1
}
