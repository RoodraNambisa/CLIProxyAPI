package config

import (
	"bytes"
	"fmt"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelconfig"
	"gopkg.in/yaml.v3"
)

// Check source types before yaml.v3 can coerce values. These errors are
// authoritative even when a typed decode failure would allow standby.
func validateConfigSourceFields(docs configStream) error {
	data := docs.head
	if err := validateWebImageAggregationYAML(data); err != nil {
		return err
	}
	if err := validateChatGPTWebLifecycleOptionsYAML(data); err != nil {
		return fmt.Errorf("failed to parse config file: %w", err)
	}
	if err := validateCodexServiceTiersYAML(data); err != nil {
		return err
	}
	if err := validateCredentialWeightYAML(data); err != nil {
		return err
	}
	if err := validateCredentialRequestRetryYAML(data); err != nil {
		return err
	}
	if err := validateRequestScopedErrorsYAML(data); err != nil {
		return err
	}
	if err := validateModelCatalogFieldsYAML(data); err != nil {
		return err
	}
	if err := validateCodexKeyOptionsYAML(data); err != nil {
		return err
	}
	if err := validateCodexLiveEnabledYAML(data); err != nil {
		return err
	}
	if err := validateRequestPolicyBooleansYAML(data); err != nil {
		return err
	}
	if err := validateCodexLiveMediaYAML(data); err != nil {
		return err
	}
	if docs.count == 0 {
		return nil
	}
	root := docs.first.Content[0]
	if err := validateLogPolicyYAML(root); err != nil {
		return err
	}
	if err := validateUsageMemoryYAML(root); err != nil {
		return err
	}
	return validateUsageDetailColumnsYAML(root)
}

// A typed []string silently coerces YAML booleans and drops null items.
func validateUsageDetailColumnsYAML(root *yaml.Node) error {
	columns := effectiveConfigValue(root, "management-ui", "usage-detail-columns")
	if columns == nil {
		return nil
	}
	if columns.Kind != yaml.SequenceNode {
		return fmt.Errorf("management-ui.usage-detail-columns must be a list of strings")
	}
	for i, item := range columns.Content {
		item = yamlAliasTarget(item)
		if item == nil || item.Kind != yaml.ScalarNode || item.ShortTag() != "!!str" {
			return fmt.Errorf("management-ui.usage-detail-columns[%d] must be a string", i)
		}
	}
	return nil
}

func decodeConfigFields(docs configStream, cfg *Config) error {
	if docs.count == 0 {
		return yaml.Unmarshal(docs.head, cfg)
	}
	err := docs.first.Decode(cfg)
	// Only an absent key may inherit the deployment default. Explicit null,
	// including a merged null, disables trust just like an empty sequence.
	if proxies := effectiveConfigValue(docs.first.Content[0], "trusted-proxies"); proxies != nil && proxies.ShortTag() == "!!null" {
		cfg.TrustedProxies = TrustedProxyList{}
	}
	return err
}

func configDecodeFailure(data []byte, decodeErr error, optional bool) (*Config, error) {
	if !optional {
		return nil, fmt.Errorf("failed to parse config file: %w", decodeErr)
	}
	// Optional loads still report errors in policies with strict decoding.
	if bytes.Contains(data, []byte("service-tier-policy")) || bytes.Contains(data, []byte("service-tier-models")) {
		return nil, fmt.Errorf("failed to parse config with service tier policies: %w", decodeErr)
	}
	if err := validateChatGPTWebAccountInfoYAML(data); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}
	if err := validateChatGPTWebSentinelYAML(data); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}
	var envelope struct {
		Solver yaml.Node `yaml:"sentinel-solver"`
	}
	if yaml.Unmarshal(data, &envelope) == nil && envelope.Solver.Kind != 0 {
		var solver sentinelconfig.Server
		if err := envelope.Solver.Decode(&solver); err != nil {
			return nil, fmt.Errorf("failed to parse sentinel-solver: %w", err)
		}
	}
	return &Config{}, nil
}
