package config

import (
	"context"
	"errors"

	"gopkg.in/yaml.v3"
)

// MigratedSourceETag identifies a successful local startup migration that
// predates file watching. It is not an invitation to upload arbitrary files.
func (cfg *Config) MigratedSourceETag() string {
	if cfg != nil && cfg.SourceETag == cfg.migrationSourceETag {
		return cfg.SourceETag
	}
	return ""
}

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
	// A YAML scalar decoded into a string may have a numeric, boolean or
	// timestamp tag. Check the actual source and its aliases before editing
	// can detach them, without treating unrelated numbers as secrets.
	unsafeKey := errors.New("cannot safely replace shared plaintext remote-management.secret-key")
	sectionIndex := directConfigKey(root, path[0])
	if sectionIndex < 0 {
		return nil, unsafeKey
	}
	section := root.Content[sectionIndex+1]
	keyIndex := directConfigKey(section, path[1])
	if keyIndex < 0 || section.Content[keyIndex+1] != key || sharedManagementKey(root, section, key, original) {
		return nil, unsafeKey
	}
	hash := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: hashed}
	if err = editConfigMapping(root, root, path, hash, false); err != nil {
		return nil, unsafeKey
	}
	next, err := encodeConfigDocument(docs.first, data, docs)
	if err != nil {
		return nil, errors.New("cannot encode configuration for upload")
	}
	return next, nil
}

// Follow the physical tree once. Alias targets are compared by identity,
// including aliases to the enclosing section and aliases used as keys.
func sharedManagementKey(n, section, key *yaml.Node, secret string) bool {
	if n.Kind == yaml.AliasNode {
		return n.Alias == key || n.Alias == section
	}
	if n.Kind == yaml.ScalarNode {
		return n != key && (n.ShortTag() == "!!str" || n.ShortTag() == "!!binary") && configScalarString(n) == secret
	}
	for i, child := range n.Content {
		if n.Kind == yaml.MappingNode && i%2 == 0 && child.Kind != yaml.AliasNode {
			continue
		}
		if sharedManagementKey(child, section, key, secret) {
			return true
		}
	}
	return false
}

// SaveManagedCredentialsFromSnapshot writes only derived identity metadata.
// In particular it never serializes a resolved auth directory or other
// process-local defaults into a configuration managed by a backing store.
func SaveManagedCredentialsFromSnapshot(path string, cfg *Config, source []byte) ([]byte, error) {
	tag := SourceETag(source)
	if cfg == nil || cfg.SourceETag != "" && cfg.SourceETag != tag {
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
	if checked.SourceETag != tag {
		cfg.migrationSourceETag = checked.SourceETag
	}
	cfg.SourceETag = checked.SourceETag
	return data, nil
}
