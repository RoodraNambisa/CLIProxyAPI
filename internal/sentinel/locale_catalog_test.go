package sentinel

import (
	"reflect"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

func TestPersonaCatalogV3MatchesNavigator(t *testing.T) {
	seen := make(map[string]struct{})
	for _, entry := range browserprofile.Entries(browserprofile.Version) {
		persona := entry.Persona
		if _, exists := seen[persona.Language]; exists {
			continue
		}
		seen[persona.Language] = struct{}{}
		values, _, _ := normalizeConversationTurnstileEnvironment(
			ConversationTurnstileEnvironment{Persona: persona},
			testTime(),
		)
		languages, ok := values["window.navigator.languages"].(*conversationTurnstileArray)
		wantLanguages := browserprofile.NavigatorLanguages(persona)
		wantValues := make([]any, len(wantLanguages))
		for index := range wantLanguages {
			wantValues[index] = wantLanguages[index]
		}
		if values["window.navigator.language"] != persona.Language || !ok ||
			!reflect.DeepEqual(languages.items, wantValues) {
			t.Fatalf("locale %q navigator = language:%#v languages:%#v", persona.Language,
				values["window.navigator.language"], languages)
		}
	}
	if len(seen) != 1 {
		t.Fatalf("tested locale packs = %d, want 1", len(seen))
	}
}
