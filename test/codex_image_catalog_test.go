package test

import (
	"os/exec"
	"regexp"
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// Run with -count=1 after fetching upstream/main. Never fetch from the network
// in a test, and keep the pinned catalog tests usable in source-only builds.
func TestCodexImageCatalogMatchesUpstream(t *testing.T) {
	const ref = "refs/remotes/upstream/main"
	if err := exec.Command("git", "show-ref", "--verify", "--quiet", ref).Run(); err != nil {
		t.Skip("upstream/main is not available locally")
	}
	cmd := exec.Command("git", "show", ref+":internal/registry/model_definitions.go")
	cmd.Env = append(cmd.Environ(), "GIT_NO_LAZY_FETCH=1")
	source, err := cmd.Output()
	if err != nil {
		t.Fatalf("check upstream image definition location: %v", err)
	}
	ids := regexp.MustCompile(`"(gpt-image-[A-Za-z0-9.-]+)"`).FindAllSubmatch(source, -1)
	if len(ids) == 0 {
		t.Fatal("upstream image declarations changed, review catalog synchronization")
	}
	native := config.DefaultCodexImageModels()
	tools := (config.ImagesConfig{}).ResolvedImageModels()
	for _, match := range ids {
		id := string(match[1])
		if !slices.Contains(native, id) || (id != "gpt-image-1.5" && !slices.Contains(tools, id)) {
			t.Errorf("unreviewed upstream Codex image model %s", id)
		}
	}
}
