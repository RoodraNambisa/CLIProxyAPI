package config

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"golang.org/x/crypto/bcrypt"
	"gopkg.in/yaml.v3"
)

// hashSecret hashes the given secret using bcrypt.
func hashSecret(secret string) (string, error) {
	// Use default cost for simplicity.
	hashedBytes, err := bcrypt.GenerateFromPassword([]byte(secret), bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	return string(hashedBytes), nil
}

// SaveConfigPreserveComments writes the config back to YAML while preserving existing comments
// and key ordering by loading the original file into a yaml.Node tree and updating values in-place.
func SaveConfigPreserveComments(configFile string, cfg *Config) error {
	return saveConfigPreserveComments(configFile, cfg, nil, CredentialEditIntent{}, nil)
}

// ErrConfigSourceChanged means the source changed while preparing a write.
var ErrConfigSourceChanged = errors.New("configuration source changed")

// ErrRuntimeRollbackIncomplete marks a failed runtime compensation. Service
// appliers can join this with the cause even when they have already published
// the previous configuration but have not restored all dependent state.
var ErrRuntimeRollbackIncomplete = errors.New("runtime configuration rollback incomplete")

// ErrInvalidRenderedConfig indicates the rendered first document failed
// runtime validation. Do not expose decoder errors containing submitted data.
var ErrInvalidRenderedConfig = errors.New("rendered configuration failed validation")

// SaveConfigPreserveCommentsFromSnapshot checks the private draft's source
// and advances its version only after writing the exact serialized bytes.
func SaveConfigPreserveCommentsFromSnapshot(configFile string, cfg *Config, source []byte) error {
	return SaveConfigChangesFromSnapshot(configFile, cfg, nil, source)
}

// SaveConfigChangesFromSnapshot restricts a management save to the fields
// changed relative to its published snapshot. A nil baseline requests the
// existing complete typed save used by embedders and credential migration.
func SaveConfigChangesFromSnapshot(configFile string, cfg, previous *Config, source []byte) error {
	return SavePreparedConfigChangesFromSnapshot(configFile, cfg, previous, CredentialEditIntent{}, source)
}

// SavePreparedConfigChangesFromSnapshot applies a normalized candidate using
// the edit intent recorded before credential synthesis.
func SavePreparedConfigChangesFromSnapshot(configFile string, cfg, previous *Config, intent CredentialEditIntent, source []byte) error {
	tag := SourceETag(source)
	if cfg != nil && cfg.SourceETag != "" && cfg.SourceETag != tag || previous != nil && previous.SourceETag != tag {
		return ErrConfigSourceChanged
	}
	return saveConfigPreserveComments(configFile, cfg, previous, intent, &source)
}

func saveConfigPreserveComments(configFile string, cfg, previous *Config, intent CredentialEditIntent, source *[]byte) error {
	if cfg != nil {
		if errReplace := cfg.validatePayloadReplacements(); errReplace != nil {
			return errReplace
		}
	}
	if cfg == nil {
		return fmt.Errorf("config is nil")
	}
	if errLogPolicy := cfg.ValidateLogPolicy(); errLogPolicy != nil {
		return errLogPolicy
	}
	if errMemory := ValidateUsageMemoryLimits(cfg.UsageStatisticsMemoryMaxDetails, cfg.UsageStatisticsMemoryRetentionDays); errMemory != nil {
		return errMemory
	}
	if errNetwork := cfg.ValidateNetwork(); errNetwork != nil {
		return errNetwork
	}
	if errCooldown := cfg.ValidateCooldownPolicy(); errCooldown != nil {
		return errCooldown
	}
	if errAdmission := cfg.ValidateAdmission(); errAdmission != nil {
		return errAdmission
	}
	if _, errBootstrap := cfg.Codex.StreamBootstrapDuration(); errBootstrap != nil {
		return errBootstrap
	}
	if _, _, errCache := cfg.Client.Codex.WebSearchResultCache.Policy(); errCache != nil {
		return errCache
	}
	if errTiers := cfg.ValidateCodexServiceTiers(); errTiers != nil {
		return errTiers
	}
	if errQuota := cfg.ValidateCodexQuotaAutoDisable(); errQuota != nil {
		return errQuota
	}
	if errBase := cfg.ValidateCodexBaseURL(); errBase != nil {
		return errBase
	}
	if errState := cfg.ValidateCodexStateOverride(); errState != nil {
		return errState
	}
	if errTime := cfg.ValidateTimeContext(); errTime != nil {
		return errTime
	}
	if errIP := cfg.ValidateProxyIP(); errIP != nil {
		return errIP
	}
	if errGuard := cfg.ValidateCodexResponseGuard(); errGuard != nil {
		return errGuard
	}
	if errRewrite := cfg.ValidateResponseModelRewrite(); errRewrite != nil {
		return errRewrite
	}
	if errMeta := cfg.ValidateMetaKeys(); errMeta != nil {
		return errMeta
	}
	if errKeys := cfg.ValidateXAIKeys(); errKeys != nil {
		return errKeys
	}
	if errSolver := cfg.ValidateSentinelSolver(); errSolver != nil {
		return errSolver
	}
	if errTimeout := cfg.Images.ValidateRequestTimeouts(); errTimeout != nil {
		return errTimeout
	}
	if errBootstrap := cfg.Images.ChatGPTWeb.ValidateBootstrap(); errBootstrap != nil {
		return errBootstrap
	}
	if errProfiles := cfg.ChatGPTWeb.ImageUsage.ValidateModelProfiles(cfg.Images); errProfiles != nil {
		return errProfiles
	}
	normalizedFormats, errFormats := cfg.Images.NormalizedChatGPTWebModelOutputFormats()
	if errFormats != nil {
		return errFormats
	}
	if errReasoning := cfg.Images.ChatGPTWeb.ValidateReasoningMode(); errReasoning != nil {
		return errReasoning
	}
	if errWeight := cfg.ValidateCredentialWeights(); errWeight != nil {
		return errWeight
	}
	if errRetry := cfg.ValidateCredentialRequestRetries(); errRetry != nil {
		return errRetry
	}
	if errRules := cfg.ValidateRequestScopedErrorRules(); errRules != nil {
		return errRules
	}
	if errModels := cfg.ValidateModelContextLengths(); errModels != nil {
		return errModels
	}
	if err := cfg.Models.Validate(); err != nil {
		return err
	}
	if errThinking := cfg.ValidateModelThinking(); errThinking != nil {
		return errThinking
	}
	if errModalities := cfg.ValidateModelInputModalities(); errModalities != nil {
		return errModalities
	}
	if errMedia := cfg.Codex.LiveMediaRelay.Validate(); errMedia != nil {
		return errMedia
	}
	persistCfg := *cfg
	persistCfg.Images.ChatGPTWeb.ModelOutputFormats = normalizedFormats
	persistCfg.ChatGPTWeb.ImageUsage.ModelProfiles = cfg.ChatGPTWeb.ImageUsage.ResolvedModelProfiles()
	groups, errNormalizeGroups := NormalizeAPIKeyGroups(persistCfg.APIKeyGroups, persistCfg.APIKeys)
	if errNormalizeGroups != nil {
		return errNormalizeGroups
	}
	persistCfg.APIKeyGroups = groups
	// Load original YAML as a node tree to preserve comments and ordering.
	var data []byte
	var err error
	if source != nil {
		data = *source
	} else {
		data, err = ReadConfigFile(configFile)
		if err != nil {
			return err
		}
	}

	docs, err := decodeConfigStream(data)
	if err != nil {
		return err
	}
	if docs.count == 0 || docs.first.Content[0].Kind != yaml.MappingNode {
		return fmt.Errorf("expected root mapping node")
	}
	original := docs.first

	root := original.Content[0]
	// Loading expands missing or empty native allowlists. Do not pin those
	// defaults during unrelated saves, even when another image option changes.
	defaultModels := DefaultCodexImageModels()
	for _, item := range []struct {
		key      string
		endpoint *NativeImageEndpointConfig
	}{
		{"generations", &persistCfg.Images.Native.Generations},
		{"edits", &persistCfg.Images.Native.Edits},
	} {
		if slices.Equal(item.endpoint.Models, defaultModels) {
			old := effectiveConfigValue(root, "images", "native", item.key, "models")
			if old == nil || len(old.Content) == 0 {
				item.endpoint.Models = nil
			}
		}
	}
	// A complete typed save omits an empty slice. Explicitly clear a
	// previous selection without changing aliases or unrelated UI settings.
	if previous == nil && len(cfg.ManagementUI.UsageDetailColumns) == 0 {
		path := []string{"management-ui", "usage-detail-columns"}
		if old := effectiveConfigValue(root, path...); old != nil && len(old.Content) > 0 {
			if err = editConfigMapping(root, root, path, &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}, false); err != nil {
				return err
			}
		}
	}
	if previous != nil {
		if err = mergeChangedConfig(root, previous, cfg, &persistCfg, intent); err != nil {
			return err
		}
	} else if err = mergeTypedConfig(root, &persistCfg, nil); err != nil {
		return err
	}
	rendered, err := renderConfigDocument(original, data, docs, true)
	if err != nil {
		return err
	}
	if err = WriteConfigFileFromSnapshot(configFile, data, rendered); err != nil {
		return err
	}
	if source != nil {
		cfg.SourceETag = SourceETag(rendered)
	}
	return nil
}

func mergeTypedConfig(root *yaml.Node, persistCfg *Config, sections map[string]bool) error {
	// Marshal the current cfg to YAML, then unmarshal to a yaml.Node we can merge from.
	rendered, err := yaml.Marshal(persistCfg)
	if err != nil {
		return err
	}
	var generated yaml.Node
	if err = yaml.Unmarshal(rendered, &generated); err != nil {
		return err
	}
	if generated.Kind != yaml.DocumentNode || len(generated.Content) == 0 || generated.Content[0] == nil {
		return fmt.Errorf("invalid generated yaml structure")
	}
	if generated.Content[0].Kind != yaml.MappingNode {
		return fmt.Errorf("expected generated root mapping node")
	}

	if sections != nil {
		filterConfigSections(generated.Content[0], sections)
	} else if err = mergeTrustedProxies(root, generated.Content[0]); err != nil {
		return err
	} else if err = mergeLogPolicy(root, generated.Content[0]); err != nil {
		return err
	} else if err = mergeUsageMemoryLimits(root, generated.Content[0]); err != nil {
		return err
	}
	if err := prepareCredentialYAMLForSave(root); err != nil {
		return err
	}
	// Remove deprecated sections before merging back the sanitized config.
	removeLegacyAuthBlock(root)
	removeLegacyOpenAICompatAPIKeys(root)
	removeLegacyGenerativeLanguageKeys(root)
	removeDeprecatedGeminiCLIConfigRoot(root)
	removeDeprecatedGeminiCLIConfigRoot(generated.Content[0])

	pruneMappingToGeneratedKeys(root, generated.Content[0], "model-level-cooling")
	pruneMappingToGeneratedKeys(root, generated.Content[0], "oauth-excluded-models")
	pruneMappingToGeneratedKeys(root, generated.Content[0], "oauth-model-alias")
	pruneMappingToGeneratedKeys(root, generated.Content[0], "oauth-settings")
	pruneMappingToGeneratedKeys(root, generated.Content[0], "oauth-request-scoped-errors")
	if len(persistCfg.OAuthRequestScopedErrors) == 0 {
		// An explicit empty map must shadow rules inherited from a root merge.
		inherited, errRulesYAML := credentialYAMLField(root, "oauth-request-scoped-errors", make(map[*yaml.Node]bool))
		if errRulesYAML != nil {
			return errRulesYAML
		}
		if inherited != nil {
			copyNodeShallow(getOrCreateMapValue(root, "oauth-request-scoped-errors"), &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"})
		}
	}
	if findMapKeyIndex(generated.Content[0], "error-response-rewrites") < 0 {
		removeMapKey(root, "error-response-rewrites")
	}
	normalizeUsagePricingModelKeys(root)
	pruneNestedMappingToGeneratedKeys(root, generated.Content[0], "usage-pricing", "models")

	// Merge generated into original in-place, preserving comments/order of existing nodes.
	mergeMappingPreserve(root, generated.Content[0])
	if persistCfg.ProxyIP != nil {
		idx := findMapKeyIndex(root, "chatgpt-web")
		var web *yaml.Node
		if idx >= 0 {
			web = root.Content[idx+1]
		}
		if web != nil && web.Kind == yaml.MappingNode {
			i := findMapKeyIndex(web, "browser-region")
			if i >= 0 {
				region := web.Content[i+1]
				if region.Kind == yaml.MappingNode {
					for _, key := range []string{"lookup-url", "lookup-timeout-seconds", "cache-ttl-seconds", "route-cache-size", "ip-cache-size"} {
						removeMapKey(region, key)
					}
				}
			}
		}
	}
	normalizeCollectionNodeStyles(root)

	return nil
}

// Complete saves must write an explicit empty list and remove an omitted
// list even when inherited. The generic merge would skip both operations.
func mergeTrustedProxies(root, generated *yaml.Node) error {
	const key = "trusted-proxies"
	current := effectiveConfigValue(root, key)
	next := effectiveConfigValue(generated, key)
	removeMapKey(generated, key)
	if nodesStructurallyEqual(current, next) {
		return nil
	}
	if current != nil && current.Kind == yaml.SequenceNode && next != nil {
		// Keep comments on retained entries without mutating shared anchors.
		list := detachedConfigNode(current)
		mergeNodePreserve(list, next)
		next = list
	}
	return editConfigMapping(root, root, []string{key}, next, false)
}

// SaveConfigPreserveCommentsUpdateNestedScalar updates a nested scalar key path like ["a","b"]
// while preserving comments and positions.
func SaveConfigPreserveCommentsUpdateNestedScalar(configFile string, path []string, value string) error {
	return saveConfigNestedScalar(configFile, path, value, nil)
}

func saveConfigNestedScalar(configFile string, path []string, value string, sourceTag *string) error {
	data, err := ReadConfigFile(configFile)
	if err != nil {
		return err
	}
	if sourceTag != nil && *sourceTag != SourceETag(data) {
		return ErrConfigSourceChanged
	}
	updated, err := UpdateConfigYAML(data, path, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}, false)
	if err != nil {
		return err
	}
	if err = WriteConfigFileFromSnapshot(configFile, data, updated); err != nil {
		return err
	}
	if sourceTag != nil {
		*sourceTag = SourceETag(updated)
	}
	return nil
}

// NormalizeCommentIndentation left-aligns standalone UTF-8 comments in the
// first document only. Skip normalization if it would alter a scalar.
func NormalizeCommentIndentation(data []byte) []byte {
	if configUTF16Encoding(data) != nil || !bytes.Contains(data, []byte("#")) {
		return data
	}
	docs, err := decodeConfigStream(data)
	if err != nil {
		return data
	}
	first, tail := docs.head, docs.tail
	lines := bytes.Split(first, []byte("\n"))
	changed := false
	for i, line := range lines {
		trimmed := bytes.TrimLeft(line, " \t")
		if len(trimmed) == 0 || trimmed[0] != '#' {
			continue
		}
		if len(trimmed) == len(line) {
			continue
		}
		lines[i] = append([]byte(nil), trimmed...)
		changed = true
	}
	if !changed {
		return data
	}
	normalized := bytes.Join(lines, []byte("\n"))
	if docs.count > 0 {
		var check yaml.Node
		if err = yaml.Unmarshal(normalized, &check); err != nil || len(check.Content) != 1 || !nodesStructurallyEqual(docs.first.Content[0], check.Content[0]) {
			return data
		}
	}
	return append(normalized, tail...)
}

// getOrCreateMapValue finds the value node for a given key in a mapping node.
// If not found, it appends a new key/value pair and returns the new value node.
func getOrCreateMapValue(mapNode *yaml.Node, key string) *yaml.Node {
	if mapNode.Kind != yaml.MappingNode {
		mapNode.Kind = yaml.MappingNode
		mapNode.Tag = "!!map"
		mapNode.Content = nil
	}
	for i := 0; i+1 < len(mapNode.Content); i += 2 {
		k := mapNode.Content[i]
		if k.Value == key {
			return mapNode.Content[i+1]
		}
	}
	// append new key/value
	mapNode.Content = append(mapNode.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key})
	val := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: ""}
	mapNode.Content = append(mapNode.Content, val)
	return val
}
