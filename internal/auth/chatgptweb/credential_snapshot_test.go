package chatgptweb

import (
	"reflect"
	"sync"
	"testing"
)

func TestWebCredentialSnapshotMissingAndEmptyValues(t *testing.T) {
	var empty *Credential
	if empty.Clone() != nil {
		t.Fatal("absent credential acquired defaults")
	}
	for _, c := range []*Credential{{}, {Cookies: []Cookie{}, ImageQuotaRemaining: new(0), BrowserEnvironment: &BrowserEnvironmentIdentity{}}} {
		if !reflect.DeepEqual(c, c.Clone()) {
			t.Fatal("clone lost an explicitly empty or absent field")
		}
	}
}

func TestWebCredentialProjectConcurrently(t *testing.T) {
	c := &Credential{Type: Provider, CredentialUID: "sample", ImageQuotaRemaining: new(0), Cookies: []Cookie{{Name: "sample", Value: "value"}}}
	before := c.Clone()
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for range 8 {
				dst := map[string]any{}
				c.ApplyToMetadata(dst)
				if dst["image_quota_remaining"] != 0 {
					t.Error("projection lost known quota")
					return
				}
			}
		})
	}
	workers.Wait()
	if !reflect.DeepEqual(c, before) {
		t.Fatal("projection changed its source")
	}
}
