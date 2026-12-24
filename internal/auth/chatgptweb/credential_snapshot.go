package chatgptweb

import "slices"

// Clone returns an independent credential for login, refresh or observation.
// Preserve the distinction between absent data and a known zero or empty set.
func (source *Credential) Clone() *Credential {
	if source == nil {
		return nil
	}
	clone := *source
	clone.Cookies = slices.Clone(source.Cookies)
	clone.WebAuthn = cloneWebAuthnCredential(source.WebAuthn)
	clone.AdvancedAccountSecurity = CloneAdvancedAccountSecurityCredential(source.AdvancedAccountSecurity)
	if source.BrowserEnvironment != nil {
		clone.BrowserEnvironment = new(*source.BrowserEnvironment)
	}
	if source.ImageQuotaRemaining != nil {
		clone.ImageQuotaRemaining = new(*source.ImageQuotaRemaining)
	}
	return &clone
}
