package config

import "errors"

// ValidateServiceUpdate checks process ownership as well as runtime values.
func (cfg *Config) ValidateServiceUpdate(isolated bool) error {
	if isolated && cfg != nil && cfg.Pprof.Enable {
		return errors.New("pprof observes the entire process and must be managed by the host in isolated mode")
	}
	return cfg.ValidateRuntimeUpdate()
}

// ValidateRoutingSnapshot contains the policies that an auth manager must
// accept together. Standalone managers have no listener or storage settings.
// A nil pointer is the SDK's reset-to-defaults operation.
func (cfg *Config) ValidateRoutingSnapshot() error {
	if cfg == nil {
		return nil
	}
	for _, validate := range []func() error{
		cfg.ValidateAdmission,
		cfg.ValidateCooldownPolicy,
		cfg.ValidateCodexQuotaAutoDisable,
		cfg.ValidateResponseModelRewrite,
		cfg.ValidateAPIKeyPriorities,
		cfg.ValidateModelContextLengths,
		cfg.ValidateModelThinking,
		cfg.ValidateModelInputModalities,
		cfg.ValidateRequestScopedErrorRules,
	} {
		if err := validate(); err != nil {
			return err
		}
	}
	return nil
}

// ValidateRuntimeUpdate runs before a builder, embedded server or service
// publishes side effects. It is read-only: user settings are normalized by
// the configuration loader, never implicitly rewritten by the scheduler.
func (cfg *Config) ValidateRuntimeUpdate() error {
	if cfg == nil {
		return nil
	}
	if err := ValidateUsageMemoryLimits(cfg.UsageStatisticsMemoryMaxDetails, cfg.UsageStatisticsMemoryRetentionDays); err != nil {
		return err
	}
	for _, validate := range []func() error{
		cfg.ValidateLogPolicy,
		cfg.ValidateSentinelSolver,
		cfg.ValidateNetwork,
		cfg.ValidateCredentialWeights,
		cfg.ValidateCredentialRequestRetries,
		cfg.ValidateRoutingSnapshot,
		cfg.ValidateCodexServiceTiers,
		cfg.ValidateCodexStateOverride,
		cfg.Models.Validate,
		cfg.UsageBilling.Validate,
	} {
		if err := validate(); err != nil {
			return err
		}
	}
	_, err := cfg.Codex.StreamBootstrapDuration()
	return err
}
