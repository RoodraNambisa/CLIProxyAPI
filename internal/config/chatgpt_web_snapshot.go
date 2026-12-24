package config

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// CloneChatGPTWebRuntime copies just the configuration consumed by Web
// execution. Keep the Config shape for the shared logging and payload helpers.
// A reload must not retain unrelated provider credentials or client keys.
func CloneChatGPTWebRuntime(input *Config) (*Config, error) {
	if input == nil {
		return nil, nil
	}
	type policies struct {
		Web     ChatGPTWebConfig
		Images  ImagesConfig
		Payload PayloadConfig
	}
	data, err := json.Marshal(policies{Web: input.ChatGPTWeb, Images: input.Images, Payload: input.Payload})
	if err != nil {
		return nil, fmt.Errorf("marshal web runtime policies: %w", err)
	}
	defer clear(data)
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var cloned policies
	if err := decoder.Decode(&cloned); err != nil {
		return nil, fmt.Errorf("decode web runtime policies: %w", err)
	}
	snapshot := &Config{
		SDKConfig:      SDKConfig{ProxyURL: input.ProxyURL, RequestLog: input.RequestLog, Images: cloned.Images},
		CommercialMode: input.CommercialMode,
		ChatGPTWeb:     cloned.Web, Payload: cloned.Payload,
	}
	clonePayloadRawValues(snapshot.Payload.DefaultRaw, input.Payload.DefaultRaw)
	clonePayloadRawValues(snapshot.Payload.OverrideRaw, input.Payload.OverrideRaw)
	snapshot.compilePayloadReplacements()
	return snapshot, nil
}
