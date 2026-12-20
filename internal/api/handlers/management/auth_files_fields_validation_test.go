package management

import (
	"fmt"
	"testing"
)

func TestAuthFileFieldPatchDistinguishesOmittedAndReset(t *testing.T) {
	v, err := decodeAuthFileFieldValues([]byte(`{"prefix":"","websockets":false,"priority":null}`))
	if err != nil || v.prefix == nil || *v.prefix != "" || v.websockets == nil || *v.websockets || !v.prioritySet || v.priority != nil || v.note != nil {
		t.Fatalf("omitted, empty, false and null must stay distinct: %v", err)
	}
	for _, name := range []string{"prefix", "proxy_url", "routing_alias", "note", "using_api", "base_url", "websockets", "disable_cooling", "api798_url", "stream_function_call_arguments"} {
		v, err := decodeAuthFileFieldValues([]byte(fmt.Sprintf(`{"priority":2,"%s":null}`, name)))
		if err == nil || v.hasFields() {
			t.Fatalf("%s: null or partial change accepted", name)
		}
	}
}
