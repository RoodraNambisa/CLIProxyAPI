package config

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"syscall"

	log "github.com/sirupsen/logrus"
)

// LoadConfig reads and validates a YAML configuration file. A plaintext
// management key is replaced with its hash after successful validation.
func LoadConfig(configFile string) (*Config, error) {
	return LoadConfigOptional(configFile, false)
}

// LoadConfigOptional reads YAML from configFile. Optional loads can enter
// standby with an empty Config for a missing or empty file and selected
// decode or policy errors. Strict validation errors still propagate.
func LoadConfigOptional(configFile string, optional bool) (*Config, error) {
	// Read the entire configuration file into memory.
	data, err := ReadConfigFile(configFile)
	if err != nil {
		if optional {
			if os.IsNotExist(err) || errors.Is(err, syscall.EISDIR) {
				// Missing and optional: return empty config (cloud deploy standby).
				return &Config{}, nil
			}
		}
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	return parseConfigSource(data, configFile, optional)
}

// ParseConfigSnapshot reads a previous on-disk version without writing a
// hashed management key back to a file that is about to be compared.
func ParseConfigSnapshot(data []byte) (*Config, error) {
	return parseConfigSource(data, "", true)
}

// ParseConfigBytes applies the same defaults and validation as LoadConfig
// without writing a hashed secret or applying optional cloud fallbacks.
func ParseConfigBytes(data []byte) (*Config, error) {
	return parseConfigSource(data, "", false)
}

// SourceETag includes comments, aliases and fields absent from Config.
func SourceETag(data []byte) string {
	return fmt.Sprintf(`"%x"`, sha256.Sum256(data))
}

func parseConfigSource(data []byte, configFile string, optional bool) (*Config, error) {
	// A missing source and a present but empty snapshot have different tags.
	if optional && len(data) == 0 {
		if data == nil {
			return &Config{}, nil
		}
		return &Config{SourceETag: SourceETag(data)}, nil
	}

	docs, streamErr := decodeConfigStream(data)
	return parseDecodedConfig(docs, streamErr, SourceETag(data), configFile, optional)
}

func parseDecodedConfig(docs configStream, streamErr error, tag, configFile string, optional bool) (*Config, error) {
	// A malformed tail invalidates the whole stream. For a malformed first
	// document, preserve field-specific errors and optional startup behavior.
	if streamErr != nil && docs.count > 0 {
		return nil, streamErr
	}
	cfg := newConfigWithDefaults(tag)
	if err := validateConfigSourceFields(docs); err != nil {
		return nil, err
	}
	if err := decodeConfigFields(docs, cfg); err != nil {
		return configDecodeFailure(docs.head, err, optional)
	}
	if streamErr != nil {
		return nil, streamErr
	}
	warnDeprecatedAmpConfig(docs.head)
	warnDeprecatedGeminiCLIConfig(docs.head)

	if err := cfg.validateRequestPolicies(); err != nil {
		return nil, err
	}
	if err := cfg.validateUpstreamPolicies(); err != nil {
		return nil, err
	}
	if err := cfg.validateModelSettings(); err != nil {
		return nil, err
	}
	if err := cfg.RemoteManagement.normalizePanelSettings(); err != nil {
		return nil, err
	}
	if err := cfg.normalizeProviderSettings(); err != nil {
		return nil, err
	}
	if err := cfg.normalizeImageAndStreamSettings(); err != nil {
		return nil, err
	}
	if err := cfg.normalizeObservability(); err != nil {
		return nil, err
	}
	if err := cfg.ManagementUI.validateDetailColumns(); err != nil {
		return nil, err
	}

	// Only cost and request policy errors allow standby after decoding.
	if err := cfg.normalizeUsageCosts(); err != nil {
		if optional {
			return &Config{}, nil
		}
		return nil, err
	}
	if err := cfg.normalizeChatGPTWebSettings(); err != nil {
		return nil, err
	}
	if err := cfg.normalizeRequestPolicies(); err != nil {
		if optional {
			return &Config{}, nil
		}
		return nil, err
	}

	groups, err := NormalizeAPIKeyGroups(cfg.APIKeyGroups, cfg.APIKeys)
	if err != nil {
		return nil, err
	}
	cfg.APIKeyGroups = groups
	cfg.sanitizeProviders()
	if errReplace := cfg.validatePayloadReplacements(); errReplace != nil {
		return nil, errReplace
	}
	cfg.SanitizePayloadRules()
	if errManaged := cfg.ValidateAPICredentials(); errManaged != nil {
		return nil, errManaged
	}

	// Startup leaves legacy keys untouched. Only a validated management
	// secret can trigger a write, and only for a file-backed load.
	if errHash := cfg.hashManagementKey(configFile); errHash != nil {
		return nil, errHash
	}
	cfg.IndexAPICredentials()
	return cfg, nil
}

func (cfg *Config) hashManagementKey(configFile string) error {
	if cfg.RemoteManagement.SecretKey == "" || looksLikeBcrypt(cfg.RemoteManagement.SecretKey) {
		return nil
	}
	hashed, errHash := hashSecret(cfg.RemoteManagement.SecretKey)
	if errHash != nil {
		return fmt.Errorf("failed to hash remote management key: %w", errHash)
	}
	cfg.RemoteManagement.SecretKey = hashed
	if configFile == "" {
		return nil
	}

	errSave := saveConfigNestedScalar(configFile, []string{"remote-management", "secret-key"}, hashed, &cfg.SourceETag)
	switch {
	case errSave == nil:
		cfg.migrationSourceETag = cfg.SourceETag
	case errors.Is(errSave, os.ErrPermission), errors.Is(errSave, syscall.EROFS):
		// Read-only deployments may still use the in-memory hash.
		log.Warn("cannot persist the management key hash on a read-only configuration; pre-hash remote-management.secret-key")
	default:
		return fmt.Errorf("failed to persist hashed management key: %w", errSave)
	}
	return nil
}
