package auth

import "strings"

type providerRequestRetryEntry struct {
	aliases     *credentialAliasTable
	provider    string
	override    int
	hasOverride bool
}

type providerRequestRetryAggregate struct {
	aliases        map[string]int
	authCount      int
	defaultCount   int
	overrideCounts map[int]int
	maxOverride    int
}

func (idx *providerIndex) remove(id string) {
	if idx == nil {
		return
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return
	}
	entry, ok := idx.entries[id]
	if !ok {
		return
	}
	removeIDFromDependencySet(idx.ids, entry.provider, id)
	removeIDFromDependencySet(idx.prefixed, entry.provider, id)
	delete(idx.entries, id)
	aggregate := idx.retries[entry.provider]
	if aggregate == nil || aggregate.authCount <= 1 {
		delete(idx.retries, entry.provider)
		return
	}
	aggregate.remove(entry)
}

func (a *providerRequestRetryAggregate) remove(entry providerRequestRetryEntry) {
	a.authCount--
	if entry.aliases != nil {
		for key := range entry.aliases.reverse {
			if a.aliases[key] <= 1 {
				delete(a.aliases, key)
			} else {
				a.aliases[key]--
			}
		}
	}
	if !entry.hasOverride {
		a.defaultCount--
		return
	}
	if a.overrideCounts[entry.override] > 1 {
		a.overrideCounts[entry.override]--
		return
	}
	delete(a.overrideCounts, entry.override)
	if entry.override == a.maxOverride {
		a.maxOverride = 0
		for value := range a.overrideCounts {
			a.maxOverride = max(a.maxOverride, value)
		}
	}
}

func (idx *providerIndex) add(auth *Auth) {
	if idx == nil || auth == nil {
		return
	}
	id := strings.TrimSpace(auth.ID)
	provider := strings.ToLower(strings.TrimSpace(auth.Provider))
	if id == "" || provider == "" {
		return
	}
	addIDToDependencySet(idx.ids, provider, id)
	override, hasOverride := auth.RequestRetryOverride()
	if override < 0 {
		override = 0
	}
	idx.entries[id] = providerRequestRetryEntry{
		aliases:     auth.credentialAliases,
		provider:    provider,
		override:    override,
		hasOverride: hasOverride,
	}
	aggregate := idx.retries[provider]
	if aggregate == nil {
		aggregate = &providerRequestRetryAggregate{overrideCounts: make(map[int]int)}
		idx.retries[provider] = aggregate
	}
	aggregate.authCount++
	if auth.credentialAliases != nil {
		if aggregate.aliases == nil {
			aggregate.aliases = make(map[string]int)
		}
		for key := range auth.credentialAliases.reverse {
			aggregate.aliases[key]++
		}
	}
	if hasOverride {
		aggregate.overrideCounts[override]++
		if override > aggregate.maxOverride {
			aggregate.maxOverride = override
		}
	} else {
		aggregate.defaultCount++
	}
	if strings.TrimSpace(auth.Prefix) != "" {
		addIDToDependencySet(idx.prefixed, provider, id)
	}
}
