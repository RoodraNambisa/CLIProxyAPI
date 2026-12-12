package config

import (
	"fmt"

	"gopkg.in/yaml.v3"
)

func validateCodexKeyOptionsYAML(data []byte) error {
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil || len(document.Content) == 0 {
		return nil
	}
	entries, err := credentialYAMLField(document.Content[0], "codex-api-key", make(map[*yaml.Node]bool))
	if err != nil {
		return err
	}
	if entries == nil || entries.Kind != yaml.SequenceNode {
		return nil
	}
	for index, entry := range entries.Content {
		mode, err := credentialYAMLField(entry, "disable-image-generation", make(map[*yaml.Node]bool))
		if err != nil {
			return err
		}
		if mode != nil {
			var parsed *DisableImageGenerationMode
			if err := mode.Decode(&parsed); err != nil {
				return fmt.Errorf("codex-api-key[%d]: %w", index, err)
			}
		}
		value, err := credentialYAMLField(entry, "alpha-search", make(map[*yaml.Node]bool))
		if err != nil {
			return err
		}
		if err := validateRequestPolicyBoolean(value, fmt.Sprintf("codex-api-key[%d].alpha-search", index)); err != nil {
			return err
		}
	}
	return nil
}
