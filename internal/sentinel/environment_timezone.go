package sentinel

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

func (environment ConversationTurnstileEnvironment) browserTimezone() (browserprofile.Timezone, error) {
	return (browserprofile.Timezone{Name: environment.Timezone, OffsetMinutes: environment.TimezoneOffsetMinutes}).Normalized()
}
