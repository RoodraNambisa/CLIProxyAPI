package config

import (
	"encoding/json"
	"errors"
	"strings"

	"gopkg.in/yaml.v3"
)

// A nil *DisableImageGenerationMode inherits the existing server policy.
type DisableImageGenerationMode string

const (
	DisableImageGenerationOff         DisableImageGenerationMode = "false"
	DisableImageGenerationAll         DisableImageGenerationMode = "true"
	DisableImageGenerationChat        DisableImageGenerationMode = "chat"
	DisableImageGenerationPassthrough DisableImageGenerationMode = "passthrough"
)

var errImageMode = errors.New("disable-image-generation must be false, true, chat or passthrough")

func ParseDisableImageGenerationMode(value any) (DisableImageGenerationMode, error) {
	switch v := value.(type) {
	case bool:
		if v {
			return DisableImageGenerationAll, nil
		}
		return DisableImageGenerationOff, nil
	case string:
		switch mode := DisableImageGenerationMode(strings.ToLower(strings.TrimSpace(v))); mode {
		case DisableImageGenerationOff, DisableImageGenerationAll, DisableImageGenerationChat, DisableImageGenerationPassthrough:
			return mode, nil
		}
	case DisableImageGenerationMode:
		return ParseDisableImageGenerationMode(string(v))
	}
	return "", errImageMode
}

func (m DisableImageGenerationMode) MarshalYAML() (any, error) {
	switch m {
	case DisableImageGenerationOff:
		return false, nil
	case DisableImageGenerationAll:
		return true, nil
	case DisableImageGenerationChat, DisableImageGenerationPassthrough:
		return string(m), nil
	}
	return nil, errImageMode
}

func (m DisableImageGenerationMode) MarshalJSON() ([]byte, error) {
	v, err := m.MarshalYAML()
	if err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

func (m *DisableImageGenerationMode) decode(v any) error {
	mode, err := ParseDisableImageGenerationMode(v)
	if err != nil {
		return err
	}
	*m = mode
	return nil
}

func (m *DisableImageGenerationMode) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode || (node.ShortTag() != "!!str" && node.ShortTag() != "!!bool") {
		return errImageMode
	}
	return m.decode(node.Value)
}

func (m *DisableImageGenerationMode) UnmarshalJSON(data []byte) error {
	var value any
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	return m.decode(value)
}
