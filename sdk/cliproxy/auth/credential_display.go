package auth

import (
	"path"
	"strconv"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementdiag"
)

var displayWhitespace = strings.NewReplacer("\n", " ", "\t", " ")

// CredentialDisplay is for authenticated management views only. In particular
// it never includes the runtime ID, path, credential material, or client IDs.
type CredentialDisplay struct {
	Name     string `json:"name"`
	Email    string `json:"email,omitempty"`
	File     string `json:"file,omitempty"`
	Provider string `json:"provider"`
	Priority int    `json:"priority"`
	Position string `json:"position,omitempty"`
	Disabled bool   `json:"disabled,omitempty"`
}

func displayValue(a *Auth, s string) string {
	s = strings.TrimSpace(s)
	if s == "" || s == a.Index || len(s) > 512 || strings.Contains(s, "://") || strings.HasPrefix(s, "/") || strings.Contains(s, `:\`) || strings.HasPrefix(s, `\`) {
		return ""
	}
	for _, k := range [...]string{"api_key", "access_token", "refresh_token", "id_token", "session_token", "cookie"} {
		if key := a.Attributes[k]; key != "" && strings.Contains(s, key) {
			return ""
		}
		if key, _ := a.Metadata[k].(string); key != "" && strings.Contains(s, key) {
			return ""
		}
	}
	return s
}

// uniqueAuthLocked avoids silently attributing actions to the first owner
// when an index is missing or has multiple owners.
func (d *credentialDirectory) uniqueAuthLocked(index string) *Auth {
	ids := d.indexes.byIndex[index]
	if index != "" && len(ids) == 1 {
		for id := range ids {
			return d.records[id]
		}
	}
	return nil
}

// CredentialDisplayByIndex reads only the requested credential. Do not clone
// the credential pool or run text processing with the manager lock held.
func (m *Manager) CredentialDisplayByIndex(index string) (CredentialDisplay, bool) {
	return m.readCredentials().credentialDisplayByIndex(index)
}

func (view credentialReader) credentialDisplayByIndex(index string) (CredentialDisplay, bool) {
	if view.directory == nil {
		return CredentialDisplay{}, false
	}
	view.guard.RLock()
	a := view.directory.uniqueAuthLocked(index)
	if a == nil || IsRetiredGeminiCLIAuth(a) || ChatGPTWebAuthRetainedForDependents(a) {
		view.guard.RUnlock()
		return CredentialDisplay{}, false
	}
	d := CredentialDisplay{Provider: a.Provider, Priority: authPriority(a), Disabled: a.Disabled || a.Status == StatusDisabled}
	if record := a.fillOrderRecord; record != nil && record.Position > 0 {
		d.Position = strconv.FormatUint(record.Position, 10)
	}
	label := displayValue(a, a.Label)
	if a.Attributes["config_id"] != "" || a.Attributes["api_key"] != "" {
		d.Name = label
		if d.Name == "" || d.Name == a.ID || strings.EqualFold(d.Name, a.Provider+"-apikey") {
			d.Name = displayValue(a, a.Attributes["config_parent_name"])
		}
	} else {
		if f := strings.TrimSpace(a.FileName); f != "" {
			d.File = displayValue(a, path.Base(strings.ReplaceAll(f, `\`, "/")))
		}
		if email := displayValue(a, authUsageEmail(a)); strings.Contains(email, "@") {
			d.Email = email
		}
		if label != "" && !strings.EqualFold(label, a.Provider) && label != a.ID {
			d.Name = label
		} else if d.Email != "" {
			d.Name = d.Email
		} else {
			d.Name = d.File
		}
	}
	view.guard.RUnlock()
	clean := func(s string) string {
		if s == "" {
			return ""
		}
		v, _ := managementdiag.ProcessText(s, managementdiag.DetailLevelFull, 512)
		return displayWhitespace.Replace(v)
	}
	d.Name = clean(d.Name)
	if d.Email == d.Name {
		d.Email = ""
	} else {
		d.Email = clean(d.Email)
	}
	if d.File == d.Name {
		d.File = ""
	} else {
		d.File = clean(d.File)
	}
	return d, true
}

// CredentialPriorityByIndex avoids copying names or secret-bearing credential
// objects during cost queries. Missing or ambiguous references have no priority.
func (m *Manager) CredentialPriorityByIndex(index string) (int, bool) {
	return m.readCredentials().credentialPriorityByIndex(index)
}

func (view credentialReader) credentialPriorityByIndex(index string) (int, bool) {
	if view.directory == nil || index == "" {
		return 0, false
	}
	view.guard.RLock()
	a := view.directory.uniqueAuthLocked(index)
	p := authPriority(a)
	view.guard.RUnlock()
	return p, a != nil
}
