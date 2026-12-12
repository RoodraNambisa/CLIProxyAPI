package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"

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
	return saveConfigPreserveComments(configFile, cfg, nil)
}

// ErrConfigSourceChanged means the source changed while preparing a write.
var ErrConfigSourceChanged = errors.New("configuration source changed")

// SaveConfigPreserveCommentsFromSnapshot checks the private draft's source
// and advances its version only after writing the exact serialized bytes.
func SaveConfigPreserveCommentsFromSnapshot(configFile string, cfg *Config, source []byte) error {
	if cfg != nil && cfg.SourceETag != "" && cfg.SourceETag != SourceETag(source) {
		return ErrConfigSourceChanged
	}
	return saveConfigPreserveComments(configFile, cfg, &source)
}

func saveConfigPreserveComments(configFile string, cfg *Config, source *[]byte) error {
	if cfg != nil {
		if errReplace := cfg.validatePayloadReplacements(); errReplace != nil {
			return errReplace
		}
	}
	if cfg == nil {
		return fmt.Errorf("config is nil")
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
		data, err = os.ReadFile(configFile)
		if err != nil {
			return err
		}
	}

	var original yaml.Node
	if err = yaml.Unmarshal(data, &original); err != nil {
		return err
	}
	if original.Kind != yaml.DocumentNode || len(original.Content) == 0 {
		return fmt.Errorf("invalid yaml document structure")
	}
	if original.Content[0] == nil || original.Content[0].Kind != yaml.MappingNode {
		return fmt.Errorf("expected root mapping node")
	}

	// Marshal the current cfg to YAML, then unmarshal to a yaml.Node we can merge from.
	rendered, err := yaml.Marshal(&persistCfg)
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

	if err := prepareCredentialYAMLForSave(original.Content[0]); err != nil {
		return err
	}
	// Remove deprecated sections before merging back the sanitized config.
	removeLegacyAuthBlock(original.Content[0])
	removeLegacyOpenAICompatAPIKeys(original.Content[0])
	removeLegacyGenerativeLanguageKeys(original.Content[0])
	removeDeprecatedGeminiCLIConfigRoot(original.Content[0])
	removeDeprecatedGeminiCLIConfigRoot(generated.Content[0])

	pruneMappingToGeneratedKeys(original.Content[0], generated.Content[0], "model-level-cooling")
	pruneMappingToGeneratedKeys(original.Content[0], generated.Content[0], "oauth-excluded-models")
	pruneMappingToGeneratedKeys(original.Content[0], generated.Content[0], "oauth-model-alias")
	pruneMappingToGeneratedKeys(original.Content[0], generated.Content[0], "oauth-settings")
	pruneMappingToGeneratedKeys(original.Content[0], generated.Content[0], "oauth-request-scoped-errors")
	if len(persistCfg.OAuthRequestScopedErrors) == 0 {
		// An explicit empty map must shadow rules inherited from a root merge.
		inherited, errRulesYAML := credentialYAMLField(original.Content[0], "oauth-request-scoped-errors", make(map[*yaml.Node]bool))
		if errRulesYAML != nil {
			return errRulesYAML
		}
		if inherited != nil {
			copyNodeShallow(getOrCreateMapValue(original.Content[0], "oauth-request-scoped-errors"), &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"})
		}
	}
	if findMapKeyIndex(generated.Content[0], "error-response-rewrites") < 0 {
		removeMapKey(original.Content[0], "error-response-rewrites")
	}
	normalizeUsagePricingModelKeys(original.Content[0])
	pruneNestedMappingToGeneratedKeys(original.Content[0], generated.Content[0], "usage-pricing", "models")

	// Merge generated into original in-place, preserving comments/order of existing nodes.
	mergeMappingPreserve(original.Content[0], generated.Content[0])
	if persistCfg.ProxyIP != nil {
		idx := findMapKeyIndex(original.Content[0], "chatgpt-web")
		var web *yaml.Node
		if idx >= 0 {
			web = original.Content[0].Content[idx+1]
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
	normalizeCollectionNodeStyles(original.Content[0])

	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err = enc.Encode(&original); err != nil {
		_ = enc.Close()
		return err
	}
	if err = enc.Close(); err != nil {
		return err
	}
	data = NormalizeCommentIndentation(buf.Bytes())
	if source != nil {
		current, errRead := os.ReadFile(configFile)
		if errors.Is(errRead, os.ErrNotExist) || (errRead == nil && !bytes.Equal(current, *source)) {
			return ErrConfigSourceChanged
		}
		if errRead != nil {
			return errRead
		}
	}
	if err = os.WriteFile(configFile, data, 0666); err != nil {
		return err
	}
	if source != nil {
		cfg.SourceETag = SourceETag(data)
	}
	return nil
}

// SaveConfigPreserveCommentsUpdateNestedScalar updates a nested scalar key path like ["a","b"]
// while preserving comments and positions.
func SaveConfigPreserveCommentsUpdateNestedScalar(configFile string, path []string, value string) error {
	return saveConfigNestedScalar(configFile, path, value, nil)
}

func saveConfigNestedScalar(configFile string, path []string, value string, sourceTag *string) error {
	data, err := os.ReadFile(configFile)
	if err != nil {
		return err
	}
	if sourceTag != nil && *sourceTag != SourceETag(data) {
		return ErrConfigSourceChanged
	}
	var root yaml.Node
	if err = yaml.Unmarshal(data, &root); err != nil {
		return err
	}
	if root.Kind != yaml.DocumentNode || len(root.Content) == 0 {
		return fmt.Errorf("invalid yaml document structure")
	}
	node := root.Content[0]
	// descend mapping nodes following path
	for i, key := range path {
		if i == len(path)-1 {
			// set final scalar
			v := getOrCreateMapValue(node, key)
			v.Kind = yaml.ScalarNode
			v.Tag = "!!str"
			v.Value = value
		} else {
			next := getOrCreateMapValue(node, key)
			if next.Kind != yaml.MappingNode {
				next.Kind = yaml.MappingNode
				next.Tag = "!!map"
			}
			node = next
		}
	}
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err = enc.Encode(&root); err != nil {
		_ = enc.Close()
		return err
	}
	if err = enc.Close(); err != nil {
		return err
	}
	data = NormalizeCommentIndentation(buf.Bytes())
	if err = os.WriteFile(configFile, data, 0666); err != nil {
		return err
	}
	if sourceTag != nil {
		*sourceTag = SourceETag(data)
	}
	return nil
}

// NormalizeCommentIndentation removes indentation from standalone YAML comment lines to keep them left aligned.
func NormalizeCommentIndentation(data []byte) []byte {
	lines := bytes.Split(data, []byte("\n"))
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
	return bytes.Join(lines, []byte("\n"))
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
