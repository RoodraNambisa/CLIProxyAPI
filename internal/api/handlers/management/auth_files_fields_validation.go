package management

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func decodeAuthFileFieldValues(raw json.RawMessage) (authFileFieldValues, error) {
	var fields map[string]json.RawMessage
	if len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return authFileFieldValues{}, errors.New("fields must be an object")
	}
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return authFileFieldValues{}, errors.New("fields must be an object")
	}

	values := authFileFieldValues{}
	for name, value := range fields {
		switch name {
		case "routing_alias":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid routing_alias")
			}
			values.routingAlias = &decoded
		case "prefix":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid prefix")
			}
			values.prefix = &decoded
		case "proxy_url":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid proxy_url")
			}
			values.proxyURL = &decoded
		case "proxy_binding":
			values.proxyBindingSet = true
			if err := json.Unmarshal(value, &values.proxyBinding); err != nil {
				return authFileFieldValues{}, errors.New("invalid proxy_binding")
			}
			if values.proxyBinding != nil && !validEditableProxyBinding(values.proxyBinding) {
				return authFileFieldValues{}, errors.New("invalid proxy_binding: expected a versioned node reference or direct binding")
			}
		case "headers":
			var decoded map[string]string
			if err := decodeNonNullAuthField(value, &decoded); err != nil || decoded == nil {
				return authFileFieldValues{}, fmt.Errorf("invalid headers")
			}
			normalized, errNormalize := normalizeReplacementAuthHeaders(decoded)
			if errNormalize != nil {
				return authFileFieldValues{}, errNormalize
			}
			values.headers = normalized
			values.headersSet = true
		case "priority":
			values.prioritySet = true
			if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				values.priority = nil
				continue
			}
			var decoded int
			if err := json.Unmarshal(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid priority")
			}
			values.priority = &decoded
		case "weight":
			var patch credentialWeightPatch
			if err := json.Unmarshal(value, &patch); err != nil {
				return authFileFieldValues{}, err
			}
			values.weight, values.weightSet = patch.value, patch.set
		case "request_scoped_errors", "request-scoped-errors":
			var patch authFileErrorRulesPatch
			if err := json.Unmarshal(value, &patch); err != nil {
				return authFileFieldValues{}, err
			}
			// Validate both aliases; the canonical key wins even when null.
			if _, canonical := fields["request_scoped_errors"]; name == "request_scoped_errors" || !canonical {
				values.errorRules = patch
			}
		case "note":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid note")
			}
			values.note = &decoded
		case "using_api":
			var decoded bool
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid using_api")
			}
			values.usingAPI = &decoded
		case "base_url":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid base_url")
			}
			values.baseURL = &decoded
		case "xai_model_catalog_sources":
			var decoded []string
			if err := decodeNonNullAuthField(value, &decoded); err != nil || decoded == nil {
				return authFileFieldValues{}, fmt.Errorf("invalid xai_model_catalog_sources")
			}
			normalized, err := config.NormalizeXAICatalogSources(decoded)
			if err != nil {
				return authFileFieldValues{}, err
			}
			values.xaiCatalogSources = &normalized
		case "xai_model_routes":
			var decoded []config.XAIModelRoute
			if err := decodeNonNullAuthField(value, &decoded); err != nil || decoded == nil {
				return authFileFieldValues{}, fmt.Errorf("invalid xai_model_routes")
			}
			normalized, err := config.NormalizeXAIModelRoutes(decoded)
			if err != nil {
				return authFileFieldValues{}, err
			}
			values.xaiModelRoutes = &normalized
		case "stream_function_call_arguments":
			var decoded bool
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid stream_function_call_arguments")
			}
			values.streamFunctionCallArguments = &decoded
		case coreauth.TierPolicyField:
			values.tiers.Policy = value
		case coreauth.TierModelsField:
			values.tiers.Models = value
		case coreauth.CodexImageGenerationField, coreauth.CodexImageGenerationAttributeKey:
			if err := json.Unmarshal(value, &values.imageGeneration); err != nil {
				return authFileFieldValues{}, err
			}
		case "websockets":
			var decoded bool
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid websockets")
			}
			values.websockets = &decoded
		case "model_aliases", "model-aliases":
			if name == "model-aliases" && fields["model_aliases"] != nil {
				continue
			}
			aliases, err := coreauth.DecodeCredentialModelAliases(value)
			if err != nil {
				return authFileFieldValues{}, err
			}
			values.modelAliases = &aliases
		case "excluded_models":
			var decoded []string
			if err := decodeNonNullAuthField(value, &decoded); err != nil || decoded == nil {
				return authFileFieldValues{}, fmt.Errorf("invalid excluded_models")
			}
			values.excludedModels = decoded
			values.excludedSet = true
		case "disable_cooling":
			var decoded bool
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid disable_cooling")
			}
			values.disableCooling = &decoded
		case "login_method":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid login_method")
			}
			method, errNormalize := chatgptwebauth.NormalizeLoginMethod(chatgptwebauth.LoginMethod(decoded))
			if errNormalize != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid login_method")
			}
			values.loginMethod = &method
		case "api798_url":
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid api798_url")
			}
			values.api798URL = &decoded
		case config.CodexTimeContextMetadataKey, config.WebRegionMetadataKey, config.ProxyRegionMetadataKey:
			var policy any
			if err := json.Unmarshal(value, &policy); err != nil {
				return values, err
			}
			if policy != nil {
				if name == config.ProxyRegionMetadataKey {
					if _, err := config.ReadProxyRegion(policy); err != nil {
						return values, err
					}
				} else if name == config.CodexTimeContextMetadataKey {
					if _, err := config.EffectiveCodexTimeContext(config.CodexTimeContextConfig{}, policy); err != nil {
						return values, err
					}
				} else {
					if _, err := config.ApplyWebRegionOverride(config.ChatGPTWebConfig{}, policy); err != nil {
						return values, err
					}
				}
			}
			if values.regionPolicies == nil {
				values.regionPolicies = map[string]any{}
			}
			values.regionPolicies[name] = policy
		case codexauth.FingerprintModeMetadataKey:
			var decoded string
			if err := decodeNonNullAuthField(value, &decoded); err != nil {
				return authFileFieldValues{}, fmt.Errorf("invalid codex_fingerprint_mode")
			}
			mode, ok := codexauth.NormalizeFingerprintMode(decoded)
			if !ok {
				return authFileFieldValues{}, fmt.Errorf("invalid codex_fingerprint_mode")
			}
			values.codexFingerprintMode = &mode
		default:
			return authFileFieldValues{}, fmt.Errorf("unsupported field %q", name)
		}
	}
	if !values.hasFields() {
		return authFileFieldValues{}, errors.New("no fields to update")
	}
	return values, nil
}

func decodeNonNullAuthField(raw json.RawMessage, target any) error {
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return errors.New("null is not allowed")
	}
	return json.Unmarshal(raw, target)
}

func (v authFileFieldValues) hasFields() bool {
	return len(v.regionPolicies) > 0 || v.proxyBindingSet || v.routingAlias != nil || v.prefix != nil || v.proxyURL != nil || v.baseURL != nil || v.xaiCatalogSources != nil || v.xaiModelRoutes != nil || v.headersSet || v.prioritySet || v.weightSet || v.note != nil ||
		v.usingAPI != nil || v.streamFunctionCallArguments != nil || v.websockets != nil || v.excludedSet || v.modelAliases != nil || v.disableCooling != nil ||
		v.loginMethod != nil || v.api798URL != nil || v.codexFingerprintMode != nil || v.errorRules.set || v.imageGeneration.set || v.tiers.set()
}

func (v authFileFieldValues) hasNonHeaderFields() bool {
	return len(v.regionPolicies) > 0 || v.proxyBindingSet || v.routingAlias != nil || v.prefix != nil || v.proxyURL != nil || v.baseURL != nil || v.xaiCatalogSources != nil || v.xaiModelRoutes != nil || v.prioritySet || v.weightSet || v.note != nil || v.usingAPI != nil ||
		v.streamFunctionCallArguments != nil || v.websockets != nil || v.excludedSet || v.modelAliases != nil || v.disableCooling != nil || v.loginMethod != nil ||
		v.api798URL != nil || v.codexFingerprintMode != nil || v.errorRules.set || v.imageGeneration.set || v.tiers.set()
}

func validateBatchAuthFileFields(auth *coreauth.Auth, values authFileFieldValues) error {
	if values.modelAliases != nil && !coreauth.SupportsOAuthModelAliases(auth) {
		return errors.New("model_aliases requires an OAuth credential with model alias support")
	}
	if values.headersSet {
		if err := validateUserAgentHeader(values.headers); err != nil {
			return err
		}
	}
	if values.routingAlias != nil {
		if _, err := coreauth.NormalizeCredentialRoutingAlias(*values.routingAlias); err != nil {
			return err
		}
	}
	provider := strings.ToLower(strings.TrimSpace(auth.Provider))
	if values.tiers.set() {
		if provider != "codex" || auth.Attributes["config_id"] != "" {
			return errors.New("service tier policies require Codex auth files")
		}
		if err := values.tiers.merge(&config.ServiceTierSettings{}); err != nil {
			return err
		}
	}
	if values.imageGeneration.set && (provider != "codex" || auth.Attributes["config_id"] != "") {
		return errors.New("disable-image-generation is only supported for Codex auth files")
	}
	if (values.xaiCatalogSources != nil || values.xaiModelRoutes != nil) && provider != "xai" {
		return errors.New("Grok model sources and routes are only supported for xai auth files")
	}
	if values.baseURL != nil {
		if provider != "xai" && provider != "codex" {
			return errors.New("base_url is only supported for codex and xai auth files")
		}
		if _, err := config.NormalizeXAIBaseURL(*values.baseURL); err != nil {
			return err
		}
	}
	if values.usingAPI != nil && provider != "xai" {
		return errors.New("using_api is only supported for xai auth files")
	}
	if values.streamFunctionCallArguments != nil && provider != "vertex" {
		return errors.New("stream_function_call_arguments is only supported for vertex auth files")
	}
	if values.websockets != nil && provider != "xai" && provider != "codex" {
		return errors.New("websockets is only supported for codex and xai auth files")
	}
	if values.codexFingerprintMode != nil {
		if provider != "codex" {
			return errors.New("codex_fingerprint_mode is only supported for codex auth files")
		}
		if codexAuthUsesAPIKeyCredential(auth) {
			return errors.New("codex_fingerprint_mode is not supported for codex api-key auth files")
		}
	}
	for key := range values.regionPolicies {
		if key == config.CodexTimeContextMetadataKey && provider != "codex" || key == config.WebRegionMetadataKey && provider != "chatgpt-web" {
			return errors.New("region policy does not match credential provider")
		}
	}
	if values.loginMethod == nil && values.api798URL == nil {
		return nil
	}
	if provider != chatgptwebauth.Provider {
		return errors.New("login_method and api798_url are only supported for chatgpt-web auth files")
	}
	credential, errParse := chatgptwebauth.ParseCredential(auth.Metadata)
	if errParse != nil {
		return errors.New("chatgpt web credential is invalid")
	}
	if values.loginMethod != nil {
		credential.LoginMethod = *values.loginMethod
	}
	if values.api798URL != nil {
		credential.API798URL = *values.api798URL
	}
	method, errNormalize := chatgptwebauth.NormalizeLoginMethod(credential.LoginMethod)
	if errNormalize != nil {
		return errors.New("invalid login_method")
	}
	credential.LoginMethod = method
	if credential.API798URL != "" {
		if errValidate := chatgptwebauth.ValidateAPI798URL(credential.API798URL, credential.Email); errValidate != nil {
			return errors.New("invalid api798_url")
		}
	}
	if method != chatgptwebauth.LoginMethodAuto {
		if _, errResolve := chatgptwebauth.ResolveLoginMethod(credential, false); errResolve != nil {
			if resolutionError, ok := errResolve.(*chatgptwebauth.LoginMethodResolutionError); ok {
				return errors.New(resolutionError.Message)
			}
			return errors.New("selected login method is unavailable")
		}
	}
	return nil
}
