package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/store"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

type storeSettings struct {
	postgres store.PostgresStoreConfig
	git      gitStoreSettings
	object   store.ObjectStoreConfig
}

type gitStoreSettings struct {
	remote, username, password, root, branch string
}

func readStoreSettings(lookup func(string) (string, bool), writableBase, wd string) storeSettings {
	value := func(key string) string {
		for _, name := range []string{key, strings.ToLower(key)} {
			if raw, ok := lookup(name); ok {
				if trimmed := strings.TrimSpace(raw); trimmed != "" {
					return trimmed
				}
			}
		}
		return ""
	}
	root := func(key, dir string) string {
		return filepath.Join(cmp.Or(value(key), writableBase, wd), dir)
	}

	var settings storeSettings
	if dsn := value("PGSTORE_DSN"); dsn != "" {
		settings.postgres = store.PostgresStoreConfig{
			DSN:      dsn,
			Schema:   value("PGSTORE_SCHEMA"),
			SpoolDir: root("PGSTORE_LOCAL_PATH", "pgstore"),
		}
	}
	settings.git = gitStoreSettings{
		remote:   value("GITSTORE_GIT_URL"),
		username: value("GITSTORE_GIT_USERNAME"),
		password: value("GITSTORE_GIT_TOKEN"),
		root:     root("GITSTORE_LOCAL_PATH", "gitstore"),
		branch:   value("GITSTORE_GIT_BRANCH"),
	}
	settings.object = store.ObjectStoreConfig{
		Endpoint:  value("OBJECTSTORE_ENDPOINT"),
		AccessKey: value("OBJECTSTORE_ACCESS_KEY"),
		SecretKey: value("OBJECTSTORE_SECRET_KEY"),
		Bucket:    value("OBJECTSTORE_BUCKET"),
		LocalRoot: root("OBJECTSTORE_LOCAL_PATH", "objectstore"),
		PathStyle: true,
	}
	return settings
}

type storeBackend string

const (
	postgresBackend storeBackend = "postgres"
	objectBackend   storeBackend = "object"
	gitBackend      storeBackend = "git"
	fileBackend     storeBackend = "file"
)

// Selection happens before opening any store. A broken higher-priority store
// must stop startup instead of silently switching the persistence backend.
func (s *storeSettings) backend() storeBackend {
	switch {
	case s.postgres.DSN != "":
		return postgresBackend
	case s.object.Endpoint != "":
		return objectBackend
	case s.git.remote != "":
		return gitBackend
	default:
		return fileBackend
	}
}

// A local file has no preselected store. Remote stores supply both the
// configuration path and the auth directory for the same workspace.
type startupConfig struct {
	cfg    *config.Config
	path   string
	tokens coreauth.Store
}

type managedStore interface {
	coreauth.Store
	AuthDir() string
}

type mirroredStore interface {
	managedStore
	ConfigPath() string
	Bootstrap(context.Context, string) error
}

func (s storeSettings) loadConfig(wd, configPath string, cloud bool) (startupConfig, error) {
	example := filepath.Join(wd, "config.example.yaml")
	switch backend := s.backend(); backend {
	case postgresBackend:
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		tokens, err := store.NewPostgresStore(ctx, s.postgres)
		cancel()
		if err != nil {
			return startupConfig{}, fmt.Errorf("failed to initialize postgres token store: %w", err)
		}
		startup, errLoad := loadMirroredConfig(tokens, backend, example, cloud)
		if errLoad == nil {
			log.Infof("postgres-backed token store enabled, workspace path: %s", tokens.WorkDir())
		}
		return startup, errLoad
	case objectBackend:
		// Only interpret the endpoint when this backend wins precedence.
		endpoint, useSSL, err := parseObjectStoreEndpoint(s.object.Endpoint)
		if err != nil {
			return startupConfig{}, err
		}
		s.object.Endpoint, s.object.UseSSL = endpoint, useSSL
		tokens, errOpen := store.NewObjectTokenStore(s.object)
		if errOpen != nil {
			return startupConfig{}, fmt.Errorf("failed to initialize object token store: %w", errOpen)
		}
		startup, errLoad := loadMirroredConfig(tokens, backend, example, cloud)
		if errLoad == nil {
			log.Infof("object-backed token store enabled, bucket: %s", s.object.Bucket)
		}
		return startup, errLoad
	case gitBackend:
		return s.git.loadConfig(example, cloud)
	default:
		if configPath == "" {
			currentDir, err := os.Getwd()
			if err != nil {
				return startupConfig{}, fmt.Errorf("failed to get working directory: %w", err)
			}
			configPath = resolveDefaultConfigPath(currentDir)
		}
		return loadConfigFile(configPath, nil, cloud)
	}
}

func loadMirroredConfig(tokens mirroredStore, backend storeBackend, example string, cloud bool) (startupConfig, error) {
	// Bootstrapping has its own budget, independent of opening the store.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	err := tokens.Bootstrap(ctx, example)
	cancel()
	if err != nil {
		closeTokenStore(tokens)
		return startupConfig{}, fmt.Errorf("failed to bootstrap %s-backed config: %w", backend, err)
	}
	return loadConfigFile(tokens.ConfigPath(), tokens, cloud)
}

func loadConfigFile(path string, tokens managedStore, cloud bool) (startupConfig, error) {
	cfg, err := config.LoadConfigOptional(path, cloud)
	if err != nil {
		closeTokenStore(tokens)
		return startupConfig{}, fmt.Errorf("failed to load config: %w", err)
	}
	if cfg == nil {
		cfg = &config.Config{}
	}
	if tokens != nil {
		cfg.AuthDir = tokens.AuthDir()
	}
	return startupConfig{cfg: cfg, path: path, tokens: tokens}, nil
}

func closeTokenStore(tokens coreauth.Store) {
	if closer, ok := tokens.(io.Closer); ok {
		if err := closer.Close(); err != nil {
			log.WithError(err).Warn("failed to close token store")
		}
	}
}

func parseObjectStoreEndpoint(raw string) (endpoint string, useSSL bool, err error) {
	endpoint = strings.TrimSpace(raw)
	useSSL = true
	if strings.Contains(endpoint, "://") {
		parsed, errParse := url.Parse(endpoint)
		if errParse != nil {
			return "", false, fmt.Errorf("failed to parse object store endpoint %q: %w", raw, errParse)
		}
		switch strings.ToLower(parsed.Scheme) {
		case "http":
			useSSL = false
		case "https":
		default:
			return "", false, fmt.Errorf("unsupported object store scheme %q (only http and https are allowed)", parsed.Scheme)
		}
		if parsed.Host == "" {
			return "", false, fmt.Errorf("object store endpoint %q is missing host information", raw)
		}
		endpoint = parsed.Host + parsed.Path
	}
	return strings.TrimRight(endpoint, "/"), useSSL, nil
}

func (s gitStoreSettings) loadConfig(example string, cloud bool) (startupConfig, error) {
	tokens := store.NewGitTokenStore(s.remote, s.username, s.password, s.branch)
	tokens.SetBaseDir(filepath.Join(s.root, "auths"))
	if err := tokens.EnsureRepository(); err != nil {
		return startupConfig{}, fmt.Errorf("failed to prepare git token store: %w", err)
	}
	path := tokens.ConfigPath()
	if path == "" {
		path = filepath.Join(s.root, "config", "config.yaml")
	}
	if err := seedGitConfig(path, example, tokens.PersistConfig); err != nil {
		return startupConfig{}, err
	}
	startup, err := loadConfigFile(path, tokens, cloud)
	if err == nil {
		log.Infof("git-backed token store enabled, repository path: %s", s.root)
	}
	return startup, err
}

func seedGitConfig(path, example string, persist func(context.Context) error) error {
	_, err := os.Stat(path)
	if err == nil {
		return nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("failed to inspect git-backed config: %w", err)
	}
	if _, errExample := os.Stat(example); errExample != nil {
		return fmt.Errorf("failed to find template config file: %w", errExample)
	}
	if errCopy := misc.CopyConfigTemplate(example, path); errCopy != nil {
		return fmt.Errorf("failed to bootstrap git-backed config: %w", errCopy)
	}
	if errCommit := persist(context.Background()); errCommit != nil {
		return fmt.Errorf("failed to commit initial git-backed config: %w", errCommit)
	}
	log.Infof("git-backed config initialized from template: %s", path)
	return nil
}

func resolveDefaultConfigPath(workDir string) string {
	workDir = strings.TrimSpace(workDir)
	if workDir == "" {
		return ""
	}
	candidates := []string{
		filepath.Join(workDir, "data", "config.yaml"),
		filepath.Join(workDir, "config.yaml"),
	}
	for _, candidate := range candidates {
		info, err := os.Stat(candidate)
		if err == nil && !info.IsDir() {
			return candidate
		}
	}
	return candidates[0]
}

func cloudConfigReady(path string, port int) bool {
	info, err := os.Stat(path)
	switch {
	case err != nil:
		log.Info("Cloud deploy mode: No configuration file detected; standing by for configuration")
	case info.IsDir():
		log.Info("Cloud deploy mode: Config path is a directory; standing by for configuration")
	case port == 0:
		log.Info("Cloud deploy mode: Configuration file is empty or invalid; standing by for valid configuration")
	default:
		log.Info("Cloud deploy mode: Configuration file detected; starting service")
		return true
	}
	return false
}
