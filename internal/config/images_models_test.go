package config

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestDefaultImageModelCatalog(t *testing.T) {
	// Pin the upstream model IDs independently of the catalog implementation.
	native := []string{
		"gpt-image-2", "gpt-image-1.5",
		"gpt-image-2.5", "gpt-image-2.5-flare", "gpt-image-2.5-sunburst",
		"gpt-image-2.6", "gpt-image-2.6-flare", "gpt-image-2.6-sunburst",
	}
	tools := slices.DeleteFunc(slices.Clone(native), func(id string) bool { return id == "gpt-image-1.5" })
	cfg := ImagesConfig{}
	if cfg.ResolvedImageModel() != "gpt-image-2" || cfg.ResolvedChatGPTWebDefaultImageModel() != "gpt-image-2" {
		t.Fatal("omitting the image model must still select gpt-image-2")
	}
	for _, tc := range []struct {
		name    string
		resolve func() []string
		want    []string
	}{
		{"native", DefaultCodexImageModels, native},
		{"tool", cfg.ResolvedImageModels, tools},
		{"Web aliases", cfg.ResolvedChatGPTWebImageModels, tools},
		{"tool with custom Web aliases", ImagesConfig{ChatGPTWeb: ChatGPTWebImageConfig{ImageModels: []string{"web"}}}.ResolvedImageModels, tools},
		{"Web aliases with custom tools", ImagesConfig{ImageModels: []string{"tool"}}.ResolvedChatGPTWebImageModels, tools},
	} {
		got := tc.resolve()
		if !slices.Equal(got, tc.want) {
			t.Fatalf("%s = %v, want %v", tc.name, got, tc.want)
		}
		got[0] = "changed"
		if !slices.Equal(tc.resolve(), tc.want) {
			t.Errorf("%s shares mutable defaults", tc.name)
		}
	}
}

func TestResolvedImageModelLists(t *testing.T) {
	for _, test := range []struct {
		name      string
		cfg       ImagesConfig
		tool, web []string
	}{
		{name: "legacy alias", cfg: ImagesConfig{ImageModel: " old-image "}, tool: []string{"old-image"}, web: []string{"old-image"}},
		{name: "explicit native-only model", cfg: ImagesConfig{ImageModel: "gpt-image-1.5"}, tool: []string{"gpt-image-1.5"}, web: []string{"gpt-image-1.5"}},
		{name: "independent lists", cfg: ImagesConfig{
			ImageModels: []string{" gpt-image-2.5 ", "GPT-IMAGE-2.5", "", "custom-tool"},
			ChatGPTWeb:  ChatGPTWebImageConfig{ImageModels: []string{"web-only", " web-only ", ""}},
		}, tool: []string{"gpt-image-2", "gpt-image-2.5", "custom-tool"}, web: []string{"web-only"}},
		{name: "default included", cfg: ImagesConfig{ImageModel: "custom", ImageModels: []string{"gpt-image-2.5"}}, tool: []string{"custom", "gpt-image-2.5"}, web: []string{"custom"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			originalTool := slices.Clone(test.cfg.ImageModels)
			originalWeb := slices.Clone(test.cfg.ChatGPTWeb.ImageModels)
			if got := test.cfg.ResolvedImageModels(); !slices.Equal(got, test.tool) {
				t.Fatalf("tool models = %v, want %v", got, test.tool)
			}
			if got := test.cfg.ResolvedChatGPTWebImageModels(); !slices.Equal(got, test.web) {
				t.Fatalf("Web aliases = %v, want %v", got, test.web)
			}
			if !slices.Equal(originalTool, test.cfg.ImageModels) || !slices.Equal(originalWeb, test.cfg.ChatGPTWeb.ImageModels) {
				t.Fatal("resolving model lists mutated configuration")
			}
		})
	}
}

func TestLoadImageModelListsAndAutoCarrier(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	for _, carrier := range []string{"", "    upstream-model: gpt-5-5-custom\n"} {
		data := "images:\n  image-models: [gpt-image-2.5, ' gpt-image-2.5 ', custom]\n  chatgpt-web:\n    image-models: [web-only, web-only]\n" + carrier
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfigOptional(path, false)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(cfg.Images.ImageModels, []string{"gpt-image-2.5", "custom"}) || !slices.Equal(cfg.Images.ChatGPTWeb.ImageModels, []string{"web-only"}) {
			t.Fatalf("model lists were not normalized: %+v", cfg.Images)
		}
		wantCarrier := "auto"
		if carrier != "" {
			wantCarrier = "gpt-5-5-custom"
		}
		if got := cfg.Images.ChatGPTWeb.ResolvedUpstreamModel(); got != wantCarrier {
			t.Fatalf("carrier = %q, want %q", got, wantCarrier)
		}
	}
}

func TestImageOnlyModelLookupMatchesRegistration(t *testing.T) {
	native := NativeImageEndpointConfig{Enabled: true, Models: []string{"custom-native"}}
	for _, cfg := range []ImagesConfig{
		{},
		{ImageModel: "custom-default"},
		{ImageModel: "custom-default", ImageModels: []string{"custom-tool", "  "}},
		{ImageModels: []string{"custom-tool"}, ChatGPTWeb: ChatGPTWebImageConfig{ImageModels: []string{"web-only"}}, Native: NativeImagesConfig{Generations: native}},
		{ImageModels: []string{" "}, Native: NativeImagesConfig{Generations: native, Edits: NativeImageEndpointConfig{Enabled: true}}},
	} {
		want := append(cfg.ResolvedImageModels(), cfg.ResolvedChatGPTWebImageModels()...)
		for _, endpoint := range []NativeImageEndpointConfig{cfg.Native.Generations, cfg.Native.Edits} {
			if endpoint.Enabled {
				if len(endpoint.Models) == 0 {
					want = append(want, DefaultCodexImageModels()...)
				} else {
					want = append(want, endpoint.Models...)
				}
			}
		}
		for _, name := range append(DefaultCodexImageModels(), "custom-default", "custom-tool", "custom-native", "web-only", "gpt-6.3-astra") {
			if got := cfg.IsImageOnlyModel(name); got != slices.Contains(want, name) {
				t.Errorf("%q image-only=%v, registered models %v", name, got, want)
			}
		}
	}
}

func TestSaveNativeImageModelDefaultsRemainImplicit(t *testing.T) {
	for _, entry := range []struct {
		name, models string
		want         []string
	}{
		{"missing", "", nil},
		{"empty", "      models: [] # follow server\n", nil},
		{"custom", "      models: [gpt-image-2, gpt-image-1.5]\n", []string{"gpt-image-2", "gpt-image-1.5"}},
		{"explicit default", "      models: [" + strings.Join(DefaultCodexImageModels(), ", ") + "]\n", DefaultCodexImageModels()},
	} {
		t.Run(entry.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			before := []byte("images:\n  native:\n    generations:\n      enabled: true\n" + entry.models)
			if err := os.WriteFile(path, before, 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			original := slices.Clone(cfg.Images.Native.Generations.Models)
			cfg.Debug = true
			if err = SaveConfigPreserveComments(path, cfg); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(original, cfg.Images.Native.Generations.Models) {
				t.Fatal("saving modified the active configuration")
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var raw Config
			if err = yaml.Unmarshal(data, &raw); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(raw.Images.Native.Generations.Models, entry.want) || len(raw.Images.Native.Edits.Models) != 0 {
				t.Fatalf("unexpected lists after save: generation=%v edit=%v", raw.Images.Native.Generations.Models, raw.Images.Native.Edits.Models)
			}
			if entry.name == "empty" && !strings.Contains(string(data), "# follow server") {
				t.Error("empty list comment lost")
			}
		})
	}
}
