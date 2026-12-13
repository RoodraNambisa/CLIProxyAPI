package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"
	"golang.org/x/text/encoding/unicode"
	"gopkg.in/yaml.v3"
)

func TestConfigPersistenceIsolatesEndComments(t *testing.T) {
	for _, tail := range []string{
		"...\n# private archive\n",
		"... # last\r\n# private archive\r\n",
		"...\r# private archive\r",
		"...\n# private archive\n%YAML 1.1\n---\nrequest-retry: 100\n",
		"--- # private archive\nrequest-retry: 100\n",
	} {
		for _, utf16 := range []bool{false, true} {
			head := "request-retry: 1 # first\n# final comment\n"
			data, suffix, marker := []byte(head+tail), []byte(tail), []byte("private archive")
			if utf16 {
				encode := func(raw []byte) []byte {
					encoded, err := unicode.UTF16(unicode.BigEndian, unicode.UseBOM).NewEncoder().Bytes(raw)
					if err != nil {
						t.Fatal(err)
					}
					return encoded
				}
				data, suffix, marker = encode(data), encode(suffix)[2:], encode(marker)[2:]
			}
			for round := 2; round < 5; round++ {
				next, err := UpdateConfigYAML(data, []string{"request-retry"}, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: fmt.Sprint(round)}, false)
				if err != nil {
					t.Fatalf("rewrite %q: %v", tail, err)
				}
				if !bytes.HasSuffix(next, suffix) || bytes.Count(next, marker) != 1 {
					t.Fatalf("archive entered active document on round %d: %q", round, next)
				}
				cfg, err := ParseConfigBytes(next)
				if err != nil || cfg.RequestRetry != round {
					t.Fatalf("wrong active segment: %v", err)
				}
				data = next
			}
		}
	}
}

func TestConfigPersistencePreparesOnlyActiveManagementKey(t *testing.T) {
	archive := "---\r\n# archive\r\ndebug: invalid-as-runtime\r\n"
	input := []byte("debug: true\nremote-management:\n  secret-key: fixture-pass # keep\n" + archive)
	prepared, err := PrepareConfigUpload(input)
	if err != nil || !bytes.HasSuffix(prepared, []byte(archive)) || bytes.Contains(prepared, []byte("fixture-pass")) || !bytes.Contains(prepared, []byte("# keep")) {
		t.Fatalf("management key preparation failed: %v", err)
	}
	cfg, err := ParseConfigBytes(prepared)
	if err != nil || bcrypt.CompareHashAndPassword([]byte(cfg.RemoteManagement.SecretKey), []byte("fixture-pass")) != nil {
		t.Fatal("invalid active management hash")
	}
	again, err := PrepareConfigUpload(prepared)
	if err != nil || !bytes.Equal(again, prepared) {
		t.Fatal("upload preparation was not idempotent")
	}
	for _, shared := range []string{
		"remote-management: {secret-key: &pass fixture-pass}\ncopy: *pass\n",
		"secret: &pass fixture-pass\nremote-management: {secret-key: *pass}\n",
		"defaults: &base {secret-key: fixture-pass}\nremote-management: {<<: *base}\n",
	} {
		if data, err := PrepareConfigUpload([]byte(shared + archive)); err == nil || data != nil || strings.Contains(err.Error(), "fixture-pass") {
			t.Fatalf("unsafe shared key handling: %v", err)
		}
	}
}

func TestConfigPersistenceManagedIdentityWritesStayLocal(t *testing.T) {
	const tail = "---\r\n# archive\r\nauth-dir: ignored\r\n"
	source := []byte("auth-dir: relative\ncodex-api-key:\n  - api-key: test-key\n    base-url: https://example.invalid\n    future: true\n" + tail)
	path := streamFixture(t, source)
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthDir = "process-local-directory"
	cfg.CodexKey[0].CredentialID = "derived"
	saved, err := SaveManagedCredentialsFromSnapshot(path, cfg, source)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(saved, []byte("process-local-directory")) || !bytes.Contains(saved, []byte("auth-dir: relative")) || !bytes.Contains(saved, []byte("credential-id: derived")) || !bytes.Contains(saved, []byte("future: true")) || !bytes.HasSuffix(saved, []byte(tail)) {
		t.Fatalf("identity preparation changed unrelated config: %s", saved)
	}
	if tag, errTag := FileSourceETag(path); errTag != nil || tag != cfg.SourceETag || tag != SourceETag(saved) {
		t.Fatal("stale version after preparation")
	}
	ctx := WithConfigSourceETag(t.Context(), cfg.SourceETag)
	edited := append(bytes.Clone(saved), []byte("# later\n")...)
	if err = os.WriteFile(path, edited, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = ReadConfigForPersistence(ctx, path); !errors.Is(err, ErrConfigSourceChanged) {
		t.Fatal("persisted an unapplied version")
	}
	if _, err = SaveManagedCredentialsFromSnapshot(path, cfg, saved); !errors.Is(err, ErrConfigSourceChanged) {
		t.Fatal("overwrote an external change")
	}
}

func BenchmarkConfigStreamLargeArchive(b *testing.B) {
	for _, n := range []int{1000, 10000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			var stream strings.Builder
			stream.WriteString("debug: true\n---\n")
			for i := 0; i < n; i++ {
				fmt.Fprintf(&stream, "key%d: %d\n", i, i)
			}
			data := []byte(stream.String())
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := DecodeFirstConfigDocument(data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestConfigPersistenceValidatesHiddenArchiveNodes(t *testing.T) {
	for name, body := range map[string]string{
		"bad integer":      "v: !!int sensitive-placeholder\n",
		"bad timestamp":    "v: !!timestamp invalid\n",
		"hidden boolean":   "<<: {value: !!bool bogus}\nvalue: true\n",
		"hidden duplicate": "<<: {value: {x: 1, !!binary eA== : 2}}\nvalue: true\n",
		"complex key":      "? [not, comparable]\n: 123\n",
		"bad merge":        "v: &list [{x: true}]\n<<: *list\n",
		"alias cycle":      "<<: [{hidden: &loop {x: *loop}}]\nhidden: true\n",
	} {
		t.Run(name, func(t *testing.T) {
			data := []byte("debug: true\n---\n" + body)
			if err := ValidateConfigMirror(data); err == nil || strings.Contains(err.Error(), "sensitive-placeholder") {
				t.Fatalf("unsafe validation result: %v", err)
			}
			if next, err := PrepareConfigUpload(data); err == nil || next != nil {
				t.Fatal("published invalid archive")
			}
		})
	}
	var archive strings.Builder
	archive.WriteString("debug: false\n---\n<<:\n  a0: &a0 text\n")
	for i := 1; i <= 17; i++ {
		fmt.Fprintf(&archive, "  a%d: &a%d [*a%d,*a%d]\n", i, i, i-1, i-1)
	}
	for i := 0; i <= 17; i++ {
		fmt.Fprintf(&archive, "a%d: hidden\n", i)
	}
	if err := ValidateConfigMirror([]byte(archive.String())); err == nil {
		t.Fatal("unbounded alias expansion was accepted")
	}
}
