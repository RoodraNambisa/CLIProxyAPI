package config

import (
	"fmt"

	"gopkg.in/yaml.v3"
)

// MultimediaConfig enables independent, opt-in media surfaces. Neither
// setting alters the existing image, xAI video or Codex voice configuration.
type MultimediaConfig struct {
	CodexVideo   bool `yaml:"codex-video" json:"codex-video"`
	LiveSessions bool `yaml:"live-sessions" json:"live-sessions"`
}

// Use explicit booleans for a feature that can transfer media off the server.
// yaml.v3 otherwise accepts legacy spellings such as "on" for a bool field.
func (m *MultimediaConfig) UnmarshalYAML(node *yaml.Node) error {
	for _, key := range []string{"codex-video", "live-sessions"} {
		v, err := credentialYAMLField(node, key, make(map[*yaml.Node]bool))
		if err != nil {
			return err
		}
		if v != nil && (v.Kind != yaml.ScalarNode || v.Tag != "!!bool") {
			return fmt.Errorf("multimedia.%s must be true or false", key)
		}
	}
	type plain MultimediaConfig
	return node.Decode((*plain)(m))
}
