// Command fetch_antigravity_models connects to the Antigravity API using the
// stored auth credentials and saves the dynamically fetched model list to a
// JSON file for inspection or offline use.
//
// Usage:
//
//	go run ./cmd/fetch_antigravity_models [flags]
//
// Flags:
//
//	--auths-dir <path>  Directory containing auth JSON files (default: "auths")
//	--output    <path>  Output JSON file path             (default: "antigravity_models.json")
//	--pretty            Pretty-print the output JSON      (default: true)
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	sdkauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

const (
	antigravityBaseURLDaily        = "https://daily-cloudcode-pa.googleapis.com"
	antigravitySandboxBaseURLDaily = "https://daily-cloudcode-pa.sandbox.googleapis.com"
	antigravityBaseURLProd         = "https://cloudcode-pa.googleapis.com"
	antigravityModelsPath          = "/v1internal:fetchAvailableModels"
)

type modelOutput struct {
	Models []modelEntry `json:"models"`
}

// modelEntry contains only the fields we want to keep for static model definitions.
type modelEntry struct {
	ID                  string `json:"id"`
	Object              string `json:"object"`
	OwnedBy             string `json:"owned_by"`
	Type                string `json:"type"`
	DisplayName         string `json:"display_name"`
	Name                string `json:"name"`
	Description         string `json:"description"`
	ContextLength       int    `json:"context_length,omitempty"`
	MaxCompletionTokens int    `json:"max_completion_tokens,omitempty"`
}

func main() {
	authsDir := flag.String("auths-dir", "auths", "Directory containing auth JSON files")
	outputPath := flag.String("output", "antigravity_models.json", "Output JSON file path")
	pretty := flag.Bool("pretty", true, "Pretty-print the output JSON")
	flag.Parse()
	if err := run(*authsDir, *outputPath, *pretty); err != nil {
		fmt.Fprintln(os.Stderr, "Model export failed:", err)
		os.Exit(1)
	}
}

func run(authsDir, outputPath string, pretty bool) error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	store := sdkauth.NewFileTokenStore()
	store.SetBaseDir(authsDir)
	auths, err := store.List(ctx)
	if err != nil {
		return errors.New("cannot read credential directory")
	}
	for _, a := range auths {
		if a == nil || a.Disabled || !strings.EqualFold(strings.TrimSpace(a.Provider), "antigravity") {
			continue
		}
		fetchCtx, stop := context.WithTimeout(ctx, 30*time.Second)
		defer stop()
		sources := []string{antigravityBaseURLProd, antigravityBaseURLDaily, antigravitySandboxBaseURLDaily}
		n, err := exportModels(fetchCtx, a, sources, outputPath, pretty)
		if err != nil {
			return err
		}
		fmt.Printf("Exported %d models.\n", n)
		return nil
	}
	return errors.New("no enabled Antigravity credential")
}

func exportModels(ctx context.Context, a *coreauth.Auth, sources []string, path string, pretty bool) (int, error) {
	models, err := fetchModels(ctx, a, sources)
	if err != nil {
		return 0, err
	}
	var raw []byte
	out := modelOutput{Models: models}
	if pretty {
		raw, err = json.MarshalIndent(out, "", "  ")
	} else {
		raw, err = json.Marshal(out)
	}
	if err != nil {
		return 0, err
	}
	if err := installCatalog(ctx, path, raw); err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, errors.New("cannot replace output file")
	}
	return len(models), nil
}

// Stage the entire file alongside its destination. Failed requests, writes
// and cancellation before the rename leave the previous export in place.
func installCatalog(ctx context.Context, path string, data []byte) error {
	info, err := os.Lstat(path)
	if err == nil && !info.Mode().IsRegular() {
		return errors.New("output must be a regular file")
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".model-export-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(data); err == nil && info != nil {
		err = tmp.Chmod(info.Mode().Perm())
	}
	if err == nil {
		err = tmp.Sync()
	}
	closeErr := tmp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
