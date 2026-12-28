package live

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestProjectSecretUsesOnlyWireFields(t *testing.T) {
	const key = "project-fixture"
	const valid = `{"value":"ek_temporary","expires_at":1060,"session":{"id":"temporary"},"Value":"ignored","extra":false}`
	grant, ok := decodeProjectSecret([]byte(valid), key, 1000)
	body, err := json.Marshal(grant)
	if err != nil || !ok || string(body) != `{"value":"ek_temporary","expires_at":1060,"session":{"id":"temporary"}}` {
		t.Fatal("wrong grant projection")
	}
	for _, change := range [][2]string{
		{`"value"`, `"VALUE"`},
		{`"expires_at"`, `"Expires_at"`},
		{`"expires_at"`, `"expires_at":1001,"expires_\u0061t"`},
		{`"id":"temporary"`, `"child":{"note":"Bearer project-fixture"}`},
		{`"id":"temporary"`, `"child":["project-\u0066ixture"]`},
		{`"ek_temporary"`, `"ek_project-fixture"`},
		{`1060`, `1000`},
	} {
		if _, ok := decodeProjectSecret([]byte(strings.Replace(valid, change[0], change[1], 1)), key, 1000); ok {
			t.Errorf("invalid grant accepted for %s", change[1])
		}
	}
}
