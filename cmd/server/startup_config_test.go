package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestStoreSelectionAndWorkspaces(t *testing.T) {
	env := map[string]string{
		"PGSTORE_DSN": "  ", "pgstore_dsn": " fixture ", "PGSTORE_SCHEMA": " test ",
		"PGSTORE_LOCAL_PATH": " pg ", "pgstore_local_path": "ignored",
		"GITSTORE_GIT_URL": " git-fixture ", "gitstore_git_username": " test ",
		"gitstore_git_token": " synthetic ", "gitstore_git_branch": " branch ",
		"objectstore_endpoint": " ftp://invalid.example ", "objectstore_bucket": " bucket ",
		"OBJECTSTORE_ACCESS_KEY": " fixture ", "OBJECTSTORE_SECRET_KEY": " synthetic ",
	}
	lookup := func(key string) (string, bool) { v, ok := env[key]; return v, ok }
	stores := readStoreSettings(lookup, "writable", "work")
	if stores.backend() != postgresBackend || stores.postgres.DSN != "fixture" ||
		stores.postgres.Schema != "test" || stores.postgres.SpoolDir != filepath.Join("pg", "pgstore") {
		t.Fatal("PostgreSQL selection or explicit workspace changed")
	}
	delete(env, "pgstore_dsn")
	stores = readStoreSettings(lookup, "writable", "work")
	if stores.backend() != objectBackend || stores.object.LocalRoot != filepath.Join("writable", "objectstore") ||
		!stores.object.PathStyle || stores.object.AccessKey != "fixture" || stores.object.SecretKey != "synthetic" || stores.object.Bucket != "bucket" {
		t.Fatal("object store selection or environment fallback changed")
	}
	delete(env, "objectstore_endpoint")
	stores = readStoreSettings(lookup, "", "work")
	if stores.backend() != gitBackend || stores.git.root != filepath.Join("work", "gitstore") ||
		stores.git.username != "test" || stores.git.password != "synthetic" || stores.git.branch != "branch" {
		t.Fatal("git selection or working directory fallback changed")
	}
	delete(env, "GITSTORE_GIT_URL")
	stores = readStoreSettings(lookup, "", "work")
	if stores.backend() != fileBackend {
		t.Fatal("ancillary settings alone must not enable a remote store")
	}
}

func TestObjectStoreEndpoint(t *testing.T) {
	for _, tc := range []struct {
		raw, endpoint string
		secure        bool
		wantErr       string
	}{
		{" storage.example:9000/// ", "storage.example:9000", true, ""},
		{"http://storage.example:9000/base///", "storage.example:9000/base", false, ""},
		{"HTTPS://storage.example:8443/path/?unused=yes#ignored", "storage.example:8443/path", true, ""},
		{"https://[::1]:9000/", "[::1]:9000", true, ""},
		{"ftp://storage.example", "", false, `unsupported object store scheme "ftp" (only http and https are allowed)`},
		{"https:///path", "", false, `object store endpoint "https:///path" is missing host information`},
		{"https://[broken", "", false, `failed to parse object store endpoint "https://[broken":`},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			endpoint, secure, err := parseObjectStoreEndpoint(tc.raw)
			if tc.wantErr != "" {
				if err == nil || !strings.HasPrefix(err.Error(), tc.wantErr) {
					t.Fatalf("got %v, want prefix %q", err, tc.wantErr)
				}
			} else if err != nil || endpoint != tc.endpoint || secure != tc.secure {
				t.Fatalf("got %q secure=%t error=%v", endpoint, secure, err)
			}
		})
	}
}

func TestLocalConfigAndCloudReadiness(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(wd, "config.yaml")
	if err = os.WriteFile(path, []byte("port: 8317\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var stores storeSettings
	local, err := stores.loadConfig(wd, "", false)
	if err != nil || local.path != path || local.tokens != nil || local.cfg.Port != 8317 {
		t.Fatalf("local file selection failed: %v", err)
	}
	missing := filepath.Join(wd, "missing.yaml")
	if _, err = stores.loadConfig(wd, missing, false); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("explicit missing file must not fall back to local config: %v", err)
	}
	cloud, err := stores.loadConfig(wd, missing, true)
	if err != nil || cloud.cfg.Port != 0 || cloud.path != missing {
		t.Fatalf("cloud standby load failed: %v", err)
	}
	if cloudConfigReady(missing, 8317) || cloudConfigReady(root, 8317) || cloudConfigReady(path, 0) || !cloudConfigReady(path, 8317) {
		t.Fatal("cloud readiness requires a file and a nonzero port")
	}
}

type testMirror struct {
	coreauth.Store
	path         string
	steps        []string
	bootstrapErr error
	ctx          context.Context
	template     string
}

func (m *testMirror) Bootstrap(ctx context.Context, example string) error {
	m.steps = append(m.steps, "bootstrap")
	m.ctx, m.template = ctx, example
	return m.bootstrapErr
}

func (m *testMirror) ConfigPath() string {
	m.steps = append(m.steps, "path")
	return m.path
}

func (m *testMirror) AuthDir() string {
	m.steps = append(m.steps, "auth-dir")
	return "mirrored"
}

func (m *testMirror) Close() error {
	m.steps = append(m.steps, "close")
	return nil
}

func TestMirrorStartupOwnership(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mirror.yaml")
	if err := os.WriteFile(path, []byte("auth-dir: overridden\n"), 0600); err != nil {
		t.Fatal(err)
	}
	mirror := &testMirror{path: path}
	start := time.Now()
	loaded, err := loadMirroredConfig(mirror, postgresBackend, "example", false)
	if err != nil || loaded.cfg.AuthDir != "mirrored" || loaded.tokens != mirror || loaded.path != path {
		t.Fatalf("inconsistent mirror result: %v", err)
	}
	deadline, ok := mirror.ctx.Deadline()
	if !ok || deadline.Before(start.Add(30*time.Second)) || deadline.After(time.Now().Add(30*time.Second)) ||
		!errors.Is(mirror.ctx.Err(), context.Canceled) || mirror.template != "example" {
		t.Fatal("bootstrap must own and release its 30-second context")
	}
	if !slices.Equal(mirror.steps, []string{"bootstrap", "path", "auth-dir"}) {
		t.Fatalf("unexpected startup order: %v", mirror.steps)
	}
	closeTokenStore(loaded.tokens)
	if !slices.Equal(mirror.steps, []string{"bootstrap", "path", "auth-dir", "close"}) {
		t.Fatalf("store not released on shutdown: %v", mirror.steps)
	}

	failed := &testMirror{bootstrapErr: errors.New("unavailable")}
	_, err = loadMirroredConfig(failed, objectBackend, "example", false)
	if !errors.Is(err, failed.bootstrapErr) || err.Error() != "failed to bootstrap object-backed config: unavailable" ||
		!errors.Is(failed.ctx.Err(), context.Canceled) || !slices.Equal(failed.steps, []string{"bootstrap", "close"}) {
		t.Fatalf("bootstrap failure: %v, steps=%v", err, failed.steps)
	}
	missing := &testMirror{path: filepath.Join(t.TempDir(), "missing.yaml")}
	_, err = loadMirroredConfig(missing, postgresBackend, "example", false)
	if !errors.Is(err, os.ErrNotExist) || !slices.Equal(missing.steps, []string{"bootstrap", "path", "close"}) {
		t.Fatalf("load failure: %v, steps=%v", err, missing.steps)
	}
}

func TestSeedGitConfigOnlyWhenMissing(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "config", "config.yaml")
	template := filepath.Join(root, "example.yaml")
	calls := 0
	persist := func(ctx context.Context) error {
		calls++
		data, err := os.ReadFile(path)
		if err != nil || string(data) != "port: 1234\n" || ctx.Err() != nil {
			t.Fatalf("template must be installed before persistence: %v", err)
		}
		return nil
	}
	if err := seedGitConfig(path, template, persist); !errors.Is(err, os.ErrNotExist) || calls != 0 {
		t.Fatalf("missing template: %v, calls=%d", err, calls)
	}
	if err := os.WriteFile(template, []byte("port: 1234\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := seedGitConfig(path, template, persist); err != nil || calls != 1 {
		t.Fatalf("initial seed: %v, calls=%d", err, calls)
	}
	if err := os.Remove(template); err != nil {
		t.Fatal(err)
	}
	if err := seedGitConfig(path, template, persist); err != nil || calls != 1 {
		t.Fatalf("existing file was reseeded: %v, calls=%d", err, calls)
	}
}
