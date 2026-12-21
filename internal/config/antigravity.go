package config

// AntigravitySignaturePolicy resolves both settings from the same snapshot.
// Omitted values preserve the historical defaults for standalone clients.
func (cfg *Config) AntigravitySignaturePolicy() (enabled, strict bool) {
	enabled = cfg == nil || cfg.AntigravitySignatureCacheEnabled == nil || *cfg.AntigravitySignatureCacheEnabled
	strict = cfg != nil && cfg.AntigravitySignatureBypassStrict != nil && *cfg.AntigravitySignatureBypassStrict
	return
}
