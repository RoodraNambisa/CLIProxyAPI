package config

import (
	"context"
	"errors"

	"gopkg.in/yaml.v3"
)

type configSourceContextKey struct{}

// WithConfigSourceETag binds delayed persistence to the exact stream accepted
// by the runtime. A later edit has its own reload and must not ride this one.
func WithConfigSourceETag(ctx context.Context, tag string) context.Context {
	return context.WithValue(ctx, configSourceContextKey{}, tag)
}

// ReadConfigForPersistence also works for explicit saves without a watcher.
func ReadConfigForPersistence(ctx context.Context, path string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := ReadConfigFile(path)
	if err != nil {
		return nil, err
	}
	if tag, _ := ctx.Value(configSourceContextKey{}).(string); tag != "" && tag != SourceETag(data) {
		return nil, ErrConfigSourceChanged
	}
	return data, nil
}

// ValidateConfigMirror verifies the entire YAML stream before a download can
// replace a local file. Standby configurations can be empty or comments only.
// Do not propagate decoder diagnostics containing the source to store logs.
func ValidateConfigMirror(data []byte) error {
	_, _, err := parseConfigMirror(data)
	return err
}

func parseConfigMirror(data []byte) (configStream, *Config, error) {
	docs, err := decodeConfigStream(data)
	if err != nil || (docs.count > 0 && docs.first.Content[0].Kind != yaml.MappingNode) {
		return docs, nil, errors.New("invalid configuration YAML stream")
	}
	cfg, err := parseDecodedConfig(docs, nil, "", "", false)
	if err != nil {
		return docs, nil, errors.New("configuration failed validation")
	}
	return docs, cfg, nil
}

// PrepareConfigUpload validates the active configuration and keeps the original
// bytes whenever possible. Handle seed files before the normal startup loader
// has had a chance to hash the management key.
func PrepareConfigUpload(data []byte) ([]byte, error) {
	docs, cfg, err := parseConfigMirror(data)
	if err != nil {
		return nil, err
	}
	if cfg.RemoteManagement.SecretKey == "" {
		return data, nil
	}
	return encodeManagementKeyHash(data, docs, cfg.RemoteManagement.SecretKey)
}

func encodeManagementKeyHash(data []byte, docs configStream, hashed string) ([]byte, error) {
	path := []string{"remote-management", "secret-key"}
	key, err := ConfigYAMLValue(docs.first, path)
	var original string
	if err != nil || key.Decode(&original) != nil {
		return nil, errors.New("invalid management key")
	}
	if original == hashed {
		return data, nil
	}
	root := docs.first.Content[0]
	hash := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: hashed}
	if err = editConfigMapping(root, root, path, hash, false); err != nil || containsManagementKey(root, original) {
		return nil, errors.New("cannot safely prepare the management key for upload")
	}
	next, err := encodeConfigDocument(docs.first, data, docs)
	if err != nil {
		return nil, errors.New("cannot encode configuration for upload")
	}
	return next, nil
}

// A shared alias or an inherited secret can leave a plaintext copy behind.
// Inspect decoded values rather than matching substrings inside bcrypt hashes.
func containsManagementKey(n *yaml.Node, secret string) bool {
	if n.Kind == yaml.ScalarNode {
		return (n.ShortTag() == "!!str" || n.ShortTag() == "!!binary") && configScalarString(n) == secret
	}
	for i, child := range n.Content {
		if n.Kind == yaml.MappingNode && i%2 == 0 {
			continue
		}
		if containsManagementKey(child, secret) {
			return true
		}
	}
	return false
}

// SaveManagedCredentialsFromSnapshot writes only derived identity metadata.
// In particular it never serializes a resolved auth directory or other
// process-local defaults into a configuration managed by a backing store.
func SaveManagedCredentialsFromSnapshot(path string, cfg *Config, source []byte) ([]byte, error) {
	if cfg == nil || cfg.SourceETag != "" && cfg.SourceETag != SourceETag(source) {
		return nil, ErrConfigSourceChanged
	}
	data, err := RenderManagedCredentialsYAML(source, cfg)
	if err != nil {
		return nil, err
	}
	checked, err := ParseConfigBytes(data)
	if err != nil || len(checked.APICredentialRefs()) != len(cfg.APICredentialRefs()) {
		return nil, errors.New("invalid configuration after credential identity preparation")
	}
	if err = WriteConfigFileFromSnapshot(path, source, data); err != nil {
		return nil, err
	}
	cfg.SourceETag = checked.SourceETag
	return data, nil
}
