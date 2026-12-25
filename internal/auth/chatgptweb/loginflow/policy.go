// Package loginflow selects a login method and limits a complete flow.
// It accepts availability flags and durations, never account data or clients.
package loginflow

import (
	"fmt"
	"strings"
	"time"
)

// Method selects the interactive authentication material used during a
// ChatGPT Web login or re-login.
type Method string

const (
	Auto                    Method = "auto"
	Passkey                 Method = "passkey"
	PasswordTOTP            Method = "password_totp"
	API798                  Method = "api798"
	AdvancedSecurityPasskey Method = "advanced_security_passkey"
)

// ResolutionError reports why an explicitly selected or automatic
// login method cannot be used. It contains no credential material.
type ResolutionError struct {
	Code    string
	Message string
}

func (resolutionError *ResolutionError) Error() string {
	if resolutionError == nil {
		return "login method is unavailable"
	}
	return resolutionError.Message
}

// Normalize validates a persisted login method. Credentials that
// predate the field retain the existing automatic behavior.
func Normalize(method Method) (Method, error) {
	method = Method(strings.ToLower(strings.TrimSpace(string(method))))
	if method == "" {
		return Auto, nil
	}
	switch method {
	case Auto, Passkey, PasswordTOTP, API798, AdvancedSecurityPasskey:
		return method, nil
	default:
		return "", fmt.Errorf("unsupported chatgpt web login method %q", method)
	}
}

// Available describes which material is present in an ordinary credential.
// The account adapter validates the selected material before use.
type Available struct {
	Passkey, Password, API798 bool
	AllowAutoAPI798           bool
}

// Select takes a normalized method. Explicit choices are never downgraded.
// Advanced security requires its own validated credential schema and is
// deliberately not available through the ordinary selection path.
func Select(method Method, available Available) (Method, error) {
	switch method {
	case Passkey:
		if !available.Passkey {
			return "", &ResolutionError{Code: "passkey_credential_missing", Message: "login_method passkey requires a WebAuthn credential"}
		}
		return method, nil
	case PasswordTOTP:
		if !available.Password {
			return "", &ResolutionError{Code: "password_missing", Message: "login_method password_totp requires a password"}
		}
		return method, nil
	case API798:
		if !available.API798 {
			return "", &ResolutionError{Code: "api798_url_missing", Message: "login_method api798 requires api798_url"}
		}
		return method, nil
	case Auto:
		switch {
		case available.Passkey:
			return Passkey, nil
		case available.Password:
			return PasswordTOTP, nil
		case available.AllowAutoAPI798 && available.API798:
			return API798, nil
		default:
			return "", &ResolutionError{Code: "missing_credentials", Message: "email and a Passkey or password are required"}
		}
	default:
		return "", &ResolutionError{Code: "login_method_invalid", Message: "chatgpt web login_method is invalid"}
	}
}

// Limits apply to the entire login, including retries and backoff.
type Limits struct {
	Timeout        time.Duration
	MailboxMinimum time.Duration
}

type Plan struct {
	Timeout  time.Duration
	Attempts int
}

func (l Limits) Plan(method Method, override time.Duration, attempts int) Plan {
	timeout := l.Timeout
	if override > 0 {
		timeout = override
	}
	if method == API798 {
		timeout = max(timeout, l.MailboxMinimum)
	}
	return Plan{Timeout: timeout, Attempts: max(1, attempts)}
}
