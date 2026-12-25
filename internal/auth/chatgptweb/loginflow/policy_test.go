package loginflow

import (
	"errors"
	"testing"
	"time"
)

func TestMethodPolicyHonorsExplicitSelection(t *testing.T) {
	for _, tc := range []struct {
		method    Method
		available Available
		want      Method
		code      string
	}{
		{Auto, Available{Passkey: true, Password: true}, Passkey, ""},
		{Auto, Available{Password: true, API798: true, AllowAutoAPI798: true}, PasswordTOTP, ""},
		{Auto, Available{API798: true}, "", "missing_credentials"},
		{Auto, Available{API798: true, AllowAutoAPI798: true}, API798, ""},
		{AdvancedSecurityPasskey, Available{Passkey: true}, "", "login_method_invalid"},
		{PasswordTOTP, Available{Passkey: true}, "", "password_missing"},
		{Passkey, Available{Password: true}, "", "passkey_credential_missing"},
		{API798, Available{Password: true}, "", "api798_url_missing"},
	} {
		selected, err := Select(tc.method, tc.available)
		var reason *ResolutionError
		if selected != tc.want || (tc.code == "" && err != nil) || (tc.code != "" && (!errors.As(err, &reason) || reason.Code != tc.code)) {
			t.Errorf("select %s with %+v returned %q, %v", tc.method, tc.available, selected, err)
		}
	}
}

func TestFlowLimits(t *testing.T) {
	limits := Limits{Timeout: 10 * time.Second, MailboxMinimum: time.Minute}
	for _, tc := range []struct {
		method   Method
		override time.Duration
		attempts int
		want     Plan
	}{
		{PasswordTOTP, 0, 0, Plan{10 * time.Second, 1}},
		{Passkey, 5 * time.Second, 2, Plan{5 * time.Second, 2}},
		{API798, 5 * time.Second, 4, Plan{time.Minute, 4}},
		{API798, 2 * time.Minute, -1, Plan{2 * time.Minute, 1}},
	} {
		if got := limits.Plan(tc.method, tc.override, tc.attempts); got != tc.want {
			t.Errorf("plan %+v, want %+v", got, tc.want)
		}
	}
}
