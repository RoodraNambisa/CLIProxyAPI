package management

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestGetConfigImagePresetsAreIndependentOfAllowlists(t *testing.T) {
	cfg := &config.Config{}
	cfg.Images.ImageModel = "custom-tool"
	cfg.Images.Native.Generations.Models = []string{"custom-native"}
	h := NewHandlerWithoutConfigFilePath(cfg, nil)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodGet, "/config", nil)
	h.GetConfig(c)
	var got struct {
		Defaults codexImageModelDefaults `json:"codex-image-model-defaults"`
		Images   config.ImagesConfig     `json:"images"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	defaults := config.ImagesConfig{}
	if w.Code != http.StatusOK || !slices.Equal(got.Defaults.Native, config.DefaultCodexImageModels()) ||
		!slices.Equal(got.Defaults.Tools, defaults.ResolvedImageModels()) || got.Defaults.Default != defaults.ResolvedImageModel() {
		t.Fatalf("GET /config presets out of sync: %+v", got.Defaults)
	}
	if got.Images.ImageModel != "custom-tool" || !slices.Equal(got.Images.Native.Generations.Models, []string{"custom-native"}) {
		t.Fatal("custom model selections were lost")
	}
}

func TestWebImageFormatPresetsFollowAliasCatalog(t *testing.T) {
	cfg := &config.Config{}
	cfg.Images.ChatGPTWeb.ImageModels = []string{"custom-alias"}
	h := NewHandlerWithoutConfigFilePath(cfg, nil)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	h.GetChatGPTWebCapabilities(c)
	var response struct {
		Formats struct {
			Models    []string            `json:"default_aliases"`
			Formats   []string            `json:"default_formats"`
			Overrides map[string][]string `json:"default_overrides"`
		} `json:"image_model_output_formats"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	got := response.Formats
	if !slices.Equal(got.Models, (config.ImagesConfig{}).ResolvedChatGPTWebImageModels()) {
		t.Fatal("custom aliases replaced built-in Web presets")
	}
	for _, id := range got.Models {
		formats := got.Formats
		if override, ok := got.Overrides[id]; ok {
			formats = override
		}
		if !slices.Equal(formats, config.DefaultChatGPTWebImageOutputFormats(id)) {
			t.Errorf("wrong Web formats for %s: %v", id, formats)
		}
	}
}
