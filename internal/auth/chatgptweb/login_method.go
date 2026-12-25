package chatgptweb

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb/loginflow"
)

// Retain the account API while keeping selection policy independent of credentials.
type LoginMethod = loginflow.Method
type LoginMethodResolutionError = loginflow.ResolutionError

const (
	LoginMethodAuto                    = loginflow.Auto
	LoginMethodPasskey                 = loginflow.Passkey
	LoginMethodPasswordTOTP            = loginflow.PasswordTOTP
	LoginMethodAPI798                  = loginflow.API798
	LoginMethodAdvancedSecurityPasskey = loginflow.AdvancedSecurityPasskey
	API798LoginFeature                 = "api798_login_v1"
)

func NormalizeLoginMethod(method LoginMethod) (LoginMethod, error) {
	return loginflow.Normalize(method)
}

// ResolveLoginMethod selects exactly one interactive login method. Once a
// method is selected, authentication failures must not silently fall through
// to another method.
func ResolveLoginMethod(credential *Credential, allowAutoAPI798 bool) (LoginMethod, error) {
	if credential == nil {
		return "", &LoginMethodResolutionError{Code: "missing_credentials", Message: "chatgpt web credential is required"}
	}
	return resolveMethod(credential, credential.Email, credential.Password, allowAutoAPI798)
}

// Login planning reads only the method fields. Apply the same overrides as
// loginCredential without copying cookies or any mutable credential state.
func (input LoginInput) plannedMethod() LoginMethod {
	current := input.Credential
	if current == nil {
		current = &Credential{}
	}
	email, password := input.loginFields(current)
	method, _ := resolveMethod(current, email, password, input.AllowAutoAPI798)
	return method
}

func (input LoginInput) loginFields(current *Credential) (string, string) {
	email, password := current.Email, current.Password
	if override := strings.TrimSpace(input.Email); override != "" {
		email = override
	}
	if input.Password != "" {
		password = input.Password
	}
	return email, password
}

func resolveMethod(credential *Credential, email, password string, allowAutoAPI798 bool) (LoginMethod, error) {
	if credential.CredentialSchemaVersion == CredentialSchemaVersionAdvancedAccountSecurity {
		if errValidate := ValidateAdvancedAccountSecurityCredential(credential.AdvancedAccountSecurity); errValidate != nil {
			return "", &LoginMethodResolutionError{Code: "advanced_security_credential_invalid", Message: "advanced account security credential is invalid"}
		}
		return LoginMethodAdvancedSecurityPasskey, nil
	}
	method, errNormalize := NormalizeLoginMethod(credential.LoginMethod)
	if errNormalize != nil {
		return "", &LoginMethodResolutionError{Code: "login_method_invalid", Message: "chatgpt web login_method is invalid"}
	}
	selected, err := loginflow.Select(method, loginflow.Available{
		Passkey:         credential.WebAuthn != nil,
		Password:        strings.TrimSpace(password) != "",
		API798:          strings.TrimSpace(credential.API798URL) != "",
		AllowAutoAPI798: allowAutoAPI798,
	})
	if err != nil {
		return "", err
	}
	if selected == LoginMethodAPI798 {
		if err := ValidateAPI798URL(credential.API798URL, email); err != nil {
			msg := "login_method api798 has an invalid api798_url"
			if method == LoginMethodAuto {
				msg = "automatic API798 login has an invalid api798_url"
			}
			return "", &LoginMethodResolutionError{Code: "api798_url_invalid", Message: msg}
		}
	}
	return selected, nil
}

// ValidateAPI798URL validates the persisted receive URL without rewriting it.
// The caller may retain the original bytes, including the auth_code encoding.
func ValidateAPI798URL(rawURL, email string) error {
	_, err := normalizeAPI798RequestURL(rawURL, email)
	return err
}

// normalizeAPI798RequestURL returns the URL used for a direct provider request.
// Plain HTTP is upgraded to HTTPS while RawQuery is preserved verbatim.
func normalizeAPI798RequestURL(rawURL, email string) (string, error) {
	if rawURL == "" || strings.TrimSpace(rawURL) != rawURL {
		return "", fmt.Errorf("api798_url must be a complete API798 get_code URL")
	}
	parsed, errParse := url.Parse(rawURL)
	if errParse != nil || parsed == nil || parsed.Opaque != "" || parsed.Host == "" {
		return "", fmt.Errorf("api798_url must be a valid URL")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("api798_url must use http or https")
	}
	if parsed.User != nil || parsed.Fragment != "" || !strings.EqualFold(parsed.Hostname(), "api798.com") || parsed.Port() != "" {
		return "", fmt.Errorf("api798_url must target api798.com without credentials, a port, or a fragment")
	}
	if parsed.EscapedPath() != "/get_code" {
		return "", fmt.Errorf("api798_url path must be /get_code")
	}
	query, errQuery := parseAPI798RawQuery(parsed.RawQuery)
	if errQuery != nil {
		return "", errQuery
	}
	if len(query.email) != 1 || !strings.EqualFold(strings.TrimSpace(query.email[0]), strings.TrimSpace(email)) {
		return "", fmt.Errorf("api798_url email must match the credential email")
	}
	if len(query.rawAuthCode) != 1 || strings.TrimSpace(query.rawAuthCode[0]) == "" {
		return "", fmt.Errorf("api798_url auth_code is required")
	}
	parsed.Scheme = "https"
	return parsed.String(), nil
}

type api798RawQuery struct {
	email       []string
	rawAuthCode []string
}

// parseAPI798RawQuery deliberately does not decode auth_code. API798 treats it
// as an opaque authorization value, so its original URL encoding must survive.
func parseAPI798RawQuery(rawQuery string) (api798RawQuery, error) {
	var result api798RawQuery
	if rawQuery == "" {
		return result, fmt.Errorf("api798_url query is required")
	}
	for _, pair := range strings.Split(rawQuery, "&") {
		if pair == "" {
			return result, fmt.Errorf("api798_url query is invalid")
		}
		rawKey, rawValue, found := strings.Cut(pair, "=")
		if !found {
			return result, fmt.Errorf("api798_url query is invalid")
		}
		key, errKey := url.QueryUnescape(rawKey)
		if errKey != nil {
			return result, fmt.Errorf("api798_url query is invalid")
		}
		switch key {
		case "email":
			value, errValue := url.QueryUnescape(rawValue)
			if errValue != nil {
				return result, fmt.Errorf("api798_url email is invalid")
			}
			result.email = append(result.email, value)
		case "auth_code":
			result.rawAuthCode = append(result.rawAuthCode, rawValue)
		default:
			return result, fmt.Errorf("api798_url contains an unsupported query parameter")
		}
	}
	return result, nil
}
