package chatgptweb

import (
	"reflect"
	"testing"
	"time"
)

func TestLoginPlanningRespectsOverridesAndDoesNotMutate(t *testing.T) {
	service := newTestWebService(Options{AcquisitionTimeout: time.Second})
	credential := &Credential{Email: "person@example.com", API798URL: api798TestURL, Cookies: []Cookie{{Name: "test"}}}
	before := credential.Clone()
	input := LoginInput{Credential: credential, AllowAutoAPI798: true}
	if got := service.LoginAcquisitionTimeout(input); got != DefaultAPI798AcquisitionTimeout {
		t.Fatalf("mailbox budget %v", got)
	}
	input.Password = "fixture"
	if got := service.LoginAcquisitionTimeout(input); got != time.Second {
		t.Fatalf("password override ignored: %v", got)
	}
	input.Password = ""
	input.Email = "other@example.com"
	if got := service.LoginAcquisitionTimeout(input); got != time.Second {
		t.Fatalf("mismatched mailbox budget %v", got)
	}
	input.Email = " person@example.com  "
	input.LoginProxy = LoginProxyConfig{Enabled: true, AcquisitionTimeout: 2 * DefaultAPI798AcquisitionTimeout}
	if got := service.LoginAcquisitionTimeout(input); got != input.LoginProxy.AcquisitionTimeout {
		t.Fatalf("override %v", got)
	}
	if !reflect.DeepEqual(credential, before) {
		t.Fatal("planning mutated credential")
	}
}
