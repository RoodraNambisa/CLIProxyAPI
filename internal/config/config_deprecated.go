package config

import (
	"strings"
	"sync"

	log "github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"
)

var (
	deprecatedAmpConfigWarning       sync.Once
	deprecatedGeminiCLIConfigWarning sync.Once
	chatGPTWebTimezoneLocations      sync.Map
)

func warnDeprecatedAmpConfig(data []byte) {
	warnDeprecatedAmpConfigOnce(data, &deprecatedAmpConfigWarning, func() {
		log.Warn("amp integration has been removed; ampcode configuration is ignored; remove or rotate any retired Amp credentials")
	})
}

func warnDeprecatedGeminiCLIConfig(data []byte) {
	warnDeprecatedGeminiCLIConfigOnce(data, &deprecatedGeminiCLIConfigWarning, func() {
		log.Warn("Gemini CLI integration has been removed; legacy endpoint, model alias, and excluded-model configuration is ignored")
	})
}

func warnDeprecatedGeminiCLIConfigOnce(data []byte, once *sync.Once, warn func()) {
	if !containsDeprecatedGeminiCLIConfig(data) {
		return
	}
	once.Do(warn)
}

func containsDeprecatedGeminiCLIConfig(data []byte) bool {
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil || len(document.Content) == 0 {
		return false
	}
	return yamlConfigMappingContainsDeprecatedGeminiCLI(document.Content[0], make(map[*yaml.Node]bool))
}

func yamlConfigMappingContainsDeprecatedGeminiCLI(node *yaml.Node, visited map[*yaml.Node]bool) bool {
	node = yamlAliasTarget(node)
	if node == nil || node.Kind != yaml.MappingNode || visited[node] {
		return false
	}
	visited[node] = true
	for index := 0; index+1 < len(node.Content); index += 2 {
		key := strings.ToLower(strings.TrimSpace(node.Content[index].Value))
		value := node.Content[index+1]
		switch key {
		case "enable-gemini-cli-endpoint":
			return true
		case "oauth-model-alias", "oauth-excluded-models", "oauth-settings":
			if yamlMappingContainsKey(value, "gemini-cli", make(map[*yaml.Node]bool)) {
				return true
			}
		case "<<":
			if yamlMergedConfigContainsDeprecatedGeminiCLI(value, visited) {
				return true
			}
		}
	}
	return false
}

func yamlMergedConfigContainsDeprecatedGeminiCLI(node *yaml.Node, visited map[*yaml.Node]bool) bool {
	node = yamlAliasTarget(node)
	if node == nil {
		return false
	}
	if node.Kind == yaml.SequenceNode {
		if visited[node] {
			return false
		}
		visited[node] = true
		for _, item := range node.Content {
			if yamlMergedConfigContainsDeprecatedGeminiCLI(item, visited) {
				return true
			}
		}
		return false
	}
	return yamlConfigMappingContainsDeprecatedGeminiCLI(node, visited)
}

func yamlMappingContainsKey(node *yaml.Node, target string, visited map[*yaml.Node]bool) bool {
	node = yamlAliasTarget(node)
	if node == nil || node.Kind != yaml.MappingNode || visited[node] {
		return false
	}
	visited[node] = true
	for index := 0; index+1 < len(node.Content); index += 2 {
		key := strings.ToLower(strings.TrimSpace(node.Content[index].Value))
		if key == target {
			return true
		}
		if key == "<<" && yamlMergedMappingContainsKey(node.Content[index+1], target, visited) {
			return true
		}
	}
	return false
}

func yamlMergedMappingContainsKey(node *yaml.Node, target string, visited map[*yaml.Node]bool) bool {
	node = yamlAliasTarget(node)
	if node == nil {
		return false
	}
	if node.Kind == yaml.SequenceNode {
		if visited[node] {
			return false
		}
		visited[node] = true
		for _, item := range node.Content {
			if yamlMergedMappingContainsKey(item, target, visited) {
				return true
			}
		}
		return false
	}
	return yamlMappingContainsKey(node, target, visited)
}

func yamlAliasTarget(node *yaml.Node) *yaml.Node {
	for node != nil && node.Kind == yaml.AliasNode && node.Alias != nil {
		node = node.Alias
	}
	return node
}

func warnDeprecatedAmpConfigOnce(data []byte, once *sync.Once, warn func()) {
	if !containsDeprecatedAmpConfig(data) {
		return
	}
	once.Do(warn)
}

func containsDeprecatedAmpConfig(data []byte) bool {
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil || len(document.Content) == 0 {
		return false
	}
	return mappingContainsDeprecatedAmpConfig(document.Content[0], make(map[*yaml.Node]struct{}))
}

func mappingContainsDeprecatedAmpConfig(node *yaml.Node, visited map[*yaml.Node]struct{}) bool {
	if node == nil {
		return false
	}
	if node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	if node == nil || node.Kind != yaml.MappingNode {
		return false
	}
	if _, ok := visited[node]; ok {
		return false
	}
	visited[node] = struct{}{}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key := strings.TrimSpace(node.Content[i].Value)
		switch key {
		case "ampcode", "amp-upstream-url", "amp-upstream-api-key", "amp-restrict-management-to-localhost", "amp-model-mappings":
			return true
		}
		if key == "<<" && mergedConfigContainsDeprecatedAmp(node.Content[i+1], visited) {
			return true
		}
	}
	return false
}

func mergedConfigContainsDeprecatedAmp(node *yaml.Node, visited map[*yaml.Node]struct{}) bool {
	if node == nil {
		return false
	}
	if node.Kind == yaml.SequenceNode {
		for _, item := range node.Content {
			if mappingContainsDeprecatedAmpConfig(item, visited) {
				return true
			}
		}
		return false
	}
	return mappingContainsDeprecatedAmpConfig(node, visited)
}
