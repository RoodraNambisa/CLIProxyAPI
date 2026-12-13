package auth

import "testing"

func TestAuthCloneEmptyMapsAreIndependent(t *testing.T) {
	for name, clone := range map[string]func(*Auth) *Auth{
		"clone":           (*Auth).Clone,
		"without runtime": (*Auth).CloneWithoutRuntimeInstance,
	} {
		t.Run(name, func(t *testing.T) {
			if a := clone(&Auth{}); a.Attributes != nil || a.Metadata != nil || a.ModelStates != nil {
				t.Fatal("nil maps must stay nil")
			}
			source := &Auth{
				Attributes:  map[string]string{},
				Metadata:    map[string]any{},
				ModelStates: map[string]*ModelState{},
			}
			first, second := clone(source), clone(source)
			if first.Attributes == nil || first.Metadata == nil || first.ModelStates == nil {
				t.Fatal("empty maps must stay writable")
			}
			first.Attributes["priority"] = "5"
			first.Metadata[RoutingAliasMetadataKey] = "draft"
			first.ModelStates["test-model"] = &ModelState{Status: StatusError}
			for _, other := range []*Auth{source, second} {
				if len(other.Attributes) != 0 || len(other.Metadata) != 0 || len(other.ModelStates) != 0 {
					t.Fatalf("clone writes escaped (attributes=%d, metadata=%d, models=%d)",
						len(other.Attributes), len(other.Metadata), len(other.ModelStates))
				}
			}
		})
	}
}
