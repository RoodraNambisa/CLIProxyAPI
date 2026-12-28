package config

import (
	"fmt"

	"gopkg.in/yaml.v3"
)

// MultimediaConfig enables independent, opt-in media surfaces. No
// option alters the existing image, xAI video or Codex voice configuration.
type MultimediaConfig struct {
	CodexVideo            bool `yaml:"codex-video" json:"codex-video"`
	LiveSessions          bool `yaml:"live-sessions" json:"live-sessions"`
	Realtime              bool `yaml:"realtime" json:"realtime"`
	RealtimeClientSecrets bool `yaml:"realtime-client-secrets" json:"realtime-client-secrets"`
	Audio                 bool `yaml:"audio" json:"audio"`
	LiveTools             bool `yaml:"live-tools" json:"live-tools"`
	LiveConnections       bool `yaml:"live-connections" json:"live-connections"`
	LiveStorage           bool `yaml:"live-storage" json:"live-storage"`
}

// Use explicit booleans for a feature that can transfer media off the server.
// yaml.v3 otherwise accepts legacy spellings such as "on" for a bool field.
func (m *MultimediaConfig) UnmarshalYAML(node *yaml.Node) error {
	for _, key := range []string{"codex-video", "live-sessions", "realtime", "realtime-client-secrets", "audio", "live-tools", "live-connections", "live-storage"} {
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
