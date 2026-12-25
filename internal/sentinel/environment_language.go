package sentinel

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

func (environment ConversationTurnstileEnvironment) browserLanguage() (string, []string) {
	if environment.Locale != nil {
		return environment.Locale.Language, environment.Locale.Languages()
	}
	persona := browserprofile.CanonicalPersona(environment.Persona)
	return persona.Language, browserprofile.NavigatorLanguages(persona)
}
