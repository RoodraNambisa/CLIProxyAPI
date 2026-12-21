package management

import (
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// ProviderKeysEndpoints serves the individual provider APIs. Listing keys
// requires the credential index. Editing only requires a config transaction.
type ProviderKeysEndpoints struct {
	providerList func(*gin.Context) providerListSnapshot
	change       func(*gin.Context, func(*config.Config) bool) bool
}

func (h *Handler) ProviderKeys() ProviderKeysEndpoints {
	return ProviderKeysEndpoints{providerList: h.providerList, change: h.changeSetting}
}
