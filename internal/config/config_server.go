package config

import (
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"
)

// TLSConfig holds HTTPS server settings.
type TLSConfig struct {
	// Enable toggles HTTPS server mode.
	Enable bool `yaml:"enable" json:"enable"`
	// Cert is the path to the TLS certificate file.
	Cert string `yaml:"cert" json:"cert"`
	// Key is the path to the TLS private key file.
	Key string `yaml:"key" json:"key"`
}

// PprofConfig holds pprof HTTP server settings.
type PprofConfig struct {
	// Enable toggles the pprof HTTP debug server.
	Enable bool `yaml:"enable" json:"enable"`
	// Addr is the host:port address for the pprof HTTP server.
	Addr string `yaml:"addr" json:"addr"`
}

// RemoteManagement holds management API configuration under 'remote-management'.
type RemoteManagement struct {
	// AllowRemote toggles remote (non-localhost) access to management API.
	AllowRemote bool `yaml:"allow-remote"`
	// SecretKey is the management key (plaintext or bcrypt hashed). YAML key intentionally 'secret-key'.
	SecretKey string `yaml:"secret-key"`
	// AccessPath optionally hides management routes behind a custom single path segment.
	AccessPath string `yaml:"access-path"`
	// DisableControlPanel skips serving and syncing the bundled management UI when true.
	DisableControlPanel bool `yaml:"disable-control-panel"`
	// DisableAutoUpdatePanel disables automatic periodic background updates of the management panel asset from GitHub.
	// When false (the default), the background updater remains enabled; when true, the panel is only downloaded on first access if missing.
	DisableAutoUpdatePanel bool `yaml:"disable-auto-update-panel"`
	// PanelGitHubRepository overrides the GitHub repository used to fetch the management panel asset.
	// Accepts either a repository URL (https://github.com/org/repo) or an API releases endpoint.
	PanelGitHubRepository string `yaml:"panel-github-repository"`
	// AuthFilesPagination controls opt-in server-side pagination for the auth files management page.
	AuthFilesPagination AuthFilesPaginationConfig `yaml:"auth-files-pagination" json:"auth-files-pagination"`
	RequestCapture      RequestCapturePolicy      `yaml:"request-capture,omitempty" json:"request-capture"`

	// LiveLogs controls the in-memory management log stream.
	LiveLogs LiveLogsConfig `yaml:"live-logs" json:"live-logs"`
	// Diagnostics controls authenticated management-only diagnostic detail.
	Diagnostics ManagementDiagnosticsConfig `yaml:"diagnostics" json:"diagnostics"`
}

// UnmarshalYAML preserves existing remote-management compatibility while rejecting
// explicit null nested configuration objects.
func (cfg *RemoteManagement) UnmarshalYAML(node *yaml.Node) error {
	if cfg == nil || node == nil {
		return fmt.Errorf("remote-management must be an object")
	}
	if node.Kind == yaml.ScalarNode && node.Tag == "!!null" {
		*cfg = RemoteManagement{}
		return nil
	}
	if node.Kind != yaml.MappingNode && node.Kind != yaml.AliasNode {
		return fmt.Errorf("remote-management must be an object")
	}
	var effective map[string]any
	if err := node.Decode(&effective); err != nil {
		return fmt.Errorf("remote-management: %w", err)
	}
	if value, present := effective["auth-files-pagination"]; present && value == nil {
		return fmt.Errorf("remote-management.auth-files-pagination must be an object")
	}
	if value, present := effective["request-capture"]; present && value == nil {
		return fmt.Errorf("remote-management.request-capture must be an object")
	}
	if value, present := effective["live-logs"]; present && value == nil {
		return fmt.Errorf("remote-management.live-logs must be an object")
	}
	if value, present := effective["diagnostics"]; present && value == nil {
		return fmt.Errorf("remote-management.diagnostics must be an object")
	}
	type plainRemoteManagement RemoteManagement
	decoded := plainRemoteManagement(*cfg)
	if err := node.Decode(&decoded); err != nil {
		return fmt.Errorf("remote-management: %w", err)
	}
	*cfg = RemoteManagement(decoded)
	return nil
}

const (
	ManagementDiagnosticsDetailSafe = "safe"
	ManagementDiagnosticsDetailFull = "full"
)

// ManagementDiagnosticsConfig controls management-only diagnostic content.
type ManagementDiagnosticsConfig struct {
	DetailLevel string `yaml:"detail-level" json:"detail-level"`
}

// ResolvedDetailLevel returns the effective detail level. The zero value is safe.
func (cfg ManagementDiagnosticsConfig) ResolvedDetailLevel() string {
	if strings.EqualFold(strings.TrimSpace(cfg.DetailLevel), ManagementDiagnosticsDetailFull) {
		return ManagementDiagnosticsDetailFull
	}
	return ManagementDiagnosticsDetailSafe
}

// MarshalYAML keeps cloned and generated zero-value configurations valid.
func (cfg ManagementDiagnosticsConfig) MarshalYAML() (any, error) {
	return struct {
		DetailLevel string `yaml:"detail-level"`
	}{DetailLevel: cfg.ResolvedDetailLevel()}, nil
}

// UnmarshalYAML rejects null, scalar, unknown, and unsupported diagnostics settings.
func (cfg *ManagementDiagnosticsConfig) UnmarshalYAML(node *yaml.Node) error {
	if cfg == nil || node == nil || (node.Kind != yaml.MappingNode && node.Kind != yaml.AliasNode) {
		return fmt.Errorf("remote-management.diagnostics must be an object")
	}
	var effective map[string]any
	if err := node.Decode(&effective); err != nil {
		return fmt.Errorf("remote-management.diagnostics: %w", err)
	}
	for name, value := range effective {
		if name != "detail-level" {
			return fmt.Errorf("remote-management.diagnostics.%s is not supported", name)
		}
		if value == nil {
			return fmt.Errorf("remote-management.diagnostics.detail-level must not be null")
		}
	}
	decoded := struct {
		DetailLevel string `yaml:"detail-level"`
	}{DetailLevel: ManagementDiagnosticsDetailSafe}
	if err := node.Decode(&decoded); err != nil {
		return fmt.Errorf("remote-management.diagnostics: %w", err)
	}
	decoded.DetailLevel = strings.ToLower(strings.TrimSpace(decoded.DetailLevel))
	if decoded.DetailLevel != ManagementDiagnosticsDetailSafe && decoded.DetailLevel != ManagementDiagnosticsDetailFull {
		return fmt.Errorf("remote-management.diagnostics.detail-level must be safe or full")
	}
	*cfg = ManagementDiagnosticsConfig{DetailLevel: decoded.DetailLevel}
	return nil
}

// LiveLogsConfig controls the authenticated in-memory management log stream.
type LiveLogsConfig struct {
	Enabled bool `yaml:"enabled" json:"enabled"`
}

// UnmarshalYAML rejects null, scalar, and unknown live-logs settings.
func (cfg *LiveLogsConfig) UnmarshalYAML(node *yaml.Node) error {
	if cfg == nil || node == nil || (node.Kind != yaml.MappingNode && node.Kind != yaml.AliasNode) {
		return fmt.Errorf("remote-management.live-logs must be an object")
	}
	var effective map[string]any
	if err := node.Decode(&effective); err != nil {
		return fmt.Errorf("remote-management.live-logs: %w", err)
	}
	for name, value := range effective {
		if name != "enabled" {
			return fmt.Errorf("remote-management.live-logs.%s is not supported", name)
		}
		if value == nil {
			return fmt.Errorf("remote-management.live-logs.enabled must not be null")
		}
	}
	type plainLiveLogsConfig LiveLogsConfig
	var decoded plainLiveLogsConfig
	if err := node.Decode(&decoded); err != nil {
		return fmt.Errorf("remote-management.live-logs: %w", err)
	}
	*cfg = LiveLogsConfig(decoded)
	return nil
}

// AuthFilesPaginationConfig controls server-side pagination for auth file listings.
type AuthFilesPaginationConfig struct {
	Enabled bool `yaml:"enabled" json:"enabled"`
}

// UnmarshalYAML rejects null, scalar, and unknown auth-files-pagination settings.
func (cfg *AuthFilesPaginationConfig) UnmarshalYAML(node *yaml.Node) error {
	if cfg == nil || node == nil || (node.Kind != yaml.MappingNode && node.Kind != yaml.AliasNode) {
		return fmt.Errorf("remote-management.auth-files-pagination must be an object")
	}
	var effective map[string]any
	if err := node.Decode(&effective); err != nil {
		return fmt.Errorf("remote-management.auth-files-pagination: %w", err)
	}
	for name, value := range effective {
		if name != "enabled" {
			return fmt.Errorf("remote-management.auth-files-pagination.%s is not supported", name)
		}
		if value == nil {
			return fmt.Errorf("remote-management.auth-files-pagination.enabled must not be null")
		}
	}
	type plainAuthFilesPaginationConfig AuthFilesPaginationConfig
	var decoded plainAuthFilesPaginationConfig
	if err := node.Decode(&decoded); err != nil {
		return fmt.Errorf("remote-management.auth-files-pagination: %w", err)
	}
	*cfg = AuthFilesPaginationConfig(decoded)
	return nil
}
