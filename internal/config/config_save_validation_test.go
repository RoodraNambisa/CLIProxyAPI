package config

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"testing"
)

func TestConfigSaveRevalidatesRenderedFirstDocument(t *testing.T) {
	// An embedder can supply a valid typed draft while the file contains
	// an invalid field inherited via a merge. The untouched section still
	// has to pass strict validation before the first byte is written.
	source := []byte("base: &base {debug: [false]}\n<<: *base\nrequest-retry: 1\nremote-management: {secret-key: fixture-only}\n---\narchive: keep\n")
	path := streamFixture(t, source)
	old := &Config{RequestRetry: 1, SourceETag: SourceETag(source)}
	draft := *old
	draft.RequestRetry = 2
	err := SaveConfigChangesFromSnapshot(path, &draft, old, source)
	if !errors.Is(err, ErrInvalidRenderedConfig) || strings.Contains(err.Error(), "fixture-only") {
		t.Fatalf("invalid rendered configuration was not rejected safely: %v", err)
	}
	if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, source) || draft.SourceETag != old.SourceETag {
		t.Fatal("validation rewrote the file or advanced the draft")
	}
}

func TestConfigLoadManagementKeyMigrationIsVersionBound(t *testing.T) {
	const tail = "--- # untouched\r\n  archive: true\r\n"
	input := []byte("remote-management: {secret-key: fixture-only}\n" + tail)
	path := streamFixture(t, input)
	parsed, err := ParseConfigBytes(input)
	if err != nil || parsed.MigratedSourceETag() != "" {
		t.Fatal("parsing without writing scheduled a migration")
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	data, err := ReadConfigFile(path)
	if err != nil || cfg.MigratedSourceETag() != SourceETag(data) || bytes.Contains(data, []byte("fixture-only")) || !bytes.HasSuffix(data, []byte(tail)) {
		t.Fatal("startup rewrite did not mark the exact stream")
	}
	draft, err := Clone(cfg)
	if err != nil || draft.MigratedSourceETag() != cfg.SourceETag {
		t.Fatal("lost migration on clone")
	}
	draft.SourceETag = SourceETag([]byte("debug: true\n"))
	if draft.MigratedSourceETag() != "" {
		t.Fatal("another version inherited a migration")
	}
	reloaded, err := LoadConfig(path)
	if err != nil || reloaded.MigratedSourceETag() != "" {
		t.Fatal("reading the stable hash created a new migration")
	}
}

func TestConfigLoadRejectsUnsafeManagementKeyRewrite(t *testing.T) {
	for _, input := range []string{
		"remote-management: {secret-key: &shared fake-plaintext}\ncopy: *shared\n",
		"base: &base {secret-key: fake-plaintext}\nremote-management: {<<: *base}\n",
		"base: &base {remote-management: {secret-key: fake-plaintext}}\n<<: *base\n",
		"base: &base {secret-key: 123456}\nremote-management: {<<: *base}\n",
		"remote-management: {secret-key: &shared 123456}\ncopy: *shared\n",
		"remote-management: &shared {secret-key: 123456}\ncopy: *shared\n",
	} {
		source := []byte(input + "---\r\narchive: keep\r\n")
		path := streamFixture(t, source)
		cfg, err := LoadConfig(path)
		if cfg != nil || err == nil || strings.Contains(err.Error(), "fake-plaintext") || strings.Contains(err.Error(), "123456") || !strings.Contains(err.Error(), "secret-key") {
			t.Fatalf("unsafe or absent startup diagnostic: %v", err)
		}
		if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, source) {
			t.Fatal("unsafe rewrite changed the stream")
		}
	}
}

func TestConfigLoadManagementKeyAllowsUnrelatedNumericValue(t *testing.T) {
	path := streamFixture(t, []byte("port: 23456\nremote-management: {secret-key: 23456}\n"))
	cfg, err := LoadConfig(path)
	if err != nil || cfg.Port != 23456 || !looksLikeBcrypt(cfg.RemoteManagement.SecretKey) {
		t.Fatal("unrelated numeric value prevented safe hashing")
	}
}

func TestConfigGroupDiagnosticsDoNotIncludeKeys(t *testing.T) {
	const key = "fixture-private-client"
	group := APIKeyGroup{APIKey: key, Providers: []string{"codex"}}
	for _, keys := range [][]string{{"other"}, {key}} {
		_, err := NormalizeAPIKeyGroups([]APIKeyGroup{group, group}, keys)
		if err == nil || strings.Contains(err.Error(), key) || !strings.Contains(err.Error(), "api-key-groups[") {
			t.Fatalf("missing or unsafe group diagnostic: %v", err)
		}
	}
}

func TestConfigLoadReadOnlyManagementKey(t *testing.T) {
	source := []byte("remote-management: {secret-key: fixture-password}\n")
	path := streamFixture(t, source)
	if err := os.Chmod(path, 0400); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(path, 0600) }()
	if file, err := os.OpenFile(path, os.O_RDWR, 0); err == nil {
		_ = file.Close()
		t.Skip("file permissions do not restrict this process")
	}
	cfg, err := LoadConfig(path)
	if err != nil || !looksLikeBcrypt(cfg.RemoteManagement.SecretKey) || cfg.MigratedSourceETag() != "" {
		t.Fatal("read-only deployment lost the in-memory hash or published an unwritten version")
	}
	if data, err := ReadConfigFile(path); err != nil || !bytes.Equal(data, source) || cfg.SourceETag != SourceETag(source) {
		t.Fatal("read-only startup changed its source")
	}
}
