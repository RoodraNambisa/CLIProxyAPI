package musecode

import (
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

func TestMergedCapabilitiesCannotBeRestoredByLaterRoute(t *testing.T) {
	first := ModelRoute{MetadataModelID: "first", DisplayName: "route label", ContextLength: 16384,
		SupportedInputModalities: []string{"text", "image"}, SupportedOutputModalities: []string{"text"},
		Thinking: &registry.ThinkingSupport{Levels: []string{"high"}}}
	second := ModelRoute{MetadataModelID: "other", Description: "fallback", ContextLength: 8192,
		SupportedInputModalities: []string{"text"}, SupportedOutputModalities: []string{"audio"}}
	entry := buildModelEntry(ModelInput{ID: "mixed", Routes: []ModelRoute{first, second, first}}, nil)
	m := entry.Metadata.MuseCode
	if m.Name != "route label" || m.Description == nil || *m.Description != "fallback" || m.Limit == nil || m.Limit.Context != 8192 {
		t.Fatal("descriptive fallback or common limit lost")
	}
	if !m.IsHidden || m.Attachment || m.ToolCall || m.Reasoning || len(m.Variants) != 0 || !slices.Equal(m.Modalities.Output, []string{"audio"}) {
		t.Fatalf("later route overrode incompatible capabilities: %+v", m)
	}
	m.Modalities.Output[0] = "mutated"
	if second.SupportedOutputModalities[0] != "audio" {
		t.Fatal("entry retained a mutable input slice")
	}
}
