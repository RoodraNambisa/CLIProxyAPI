package auth

// credentialTargetIndex supplements authIDsByIndex for authenticated target
// resolution only. Aliases must never enter the management or usage indexes.
// Ordinary, fully initialized credentials without aliases need no entries.
type credentialTargetIndex struct {
	byAlias    map[string]string
	shared     map[string]map[string]struct{}
	aliasByID  map[string]string
	recheck    map[string]targetRecheck
	possible   map[string]map[string]struct{}
	incomplete bool
}

func (idx *credentialTargetIndex) update(id string, auth *Auth) {
	// A legacy credential can still receive its index during selection.
	if !auth.indexAssigned {
		future := *auth
		if possible := future.EnsureIndex(); possible != auth.Index {
			idx.watch(id, "", possible)
		}
	}
	alias := CredentialRoutingAlias(auth)
	if idx.aliasByID[id] == alias {
		return
	}
	idx.dropAlias(id)
	if alias == "" {
		return
	}
	if idx.byAlias == nil {
		idx.byAlias = make(map[string]string)
		idx.aliasByID = make(map[string]string)
	}
	idx.aliasByID[id] = alias
	// Keep unique aliases inline. Only collisions need an owner set.
	if owner := idx.byAlias[alias]; owner != "" {
		if idx.shared == nil {
			idx.shared = make(map[string]map[string]struct{})
		}
		addIDToDependencySet(idx.shared, alias, owner)
		delete(idx.byAlias, alias)
	}
	if idx.shared[alias] != nil {
		addIDToDependencySet(idx.shared, alias, id)
	} else {
		idx.byAlias[alias] = id
	}
}

func (idx *credentialTargetIndex) dropAlias(id string) {
	if alias := idx.aliasByID[id]; alias != "" {
		delete(idx.byAlias, alias)
		removeIDFromDependencySet(idx.shared, alias, id)
		if owners := idx.shared[alias]; len(owners) == 1 {
			// Drop the potentially large bucket when a name becomes unique again.
			for remaining := range owners {
				idx.byAlias[alias] = remaining
			}
			delete(idx.shared, alias)
		}
		delete(idx.aliasByID, id)
	}
}

func (idx *credentialTargetIndex) remove(id string) {
	idx.dropAlias(id)
	idx.clearRecheck(id)
}

// Reserve an invalid selector for multiple possible restorations on the same
// instance. Each candidate must still match its current index or alias.
const anyTargetSelector = "*"

type targetRecheck struct {
	selector string
	instance string
}

func (idx *credentialTargetIndex) clearRecheck(id string) {
	if prev, ok := idx.recheck[id]; ok {
		removeIDFromDependencySet(idx.possible, prev.selector, id)
		delete(idx.recheck, id)
	}
}

func (idx *credentialTargetIndex) watch(id, instance, selector string) {
	if selector == "" {
		return
	}
	if idx.recheck == nil {
		idx.recheck = make(map[string]targetRecheck)
		idx.possible = make(map[string]map[string]struct{})
	}
	if prev, ok := idx.recheck[id]; ok {
		if instance == "" {
			instance = prev.instance
		}
		if prev.selector != selector {
			if prev.selector != anyTargetSelector {
				removeIDFromDependencySet(idx.possible, prev.selector, id)
			}
			selector = anyTargetSelector
		}
	}
	idx.recheck[id] = targetRecheck{selector, instance}
	addIDToDependencySet(idx.possible, selector, id)
}

func (idx *credentialTargetIndex) prepareReplacement(id string, old, next *Auth) {
	// An in-flight Web result can restore its pre-result snapshot in place
	// on the same instance. Include this ID even for its former selector.
	if old == nil || old.instanceID == "" || old.instanceID != next.instanceID || !isNativeChatGPTWebCredentialAuth(old) {
		idx.clearRecheck(id)
		return
	}
	if prev := idx.aliasByID[id]; prev != "" && prev != CredentialRoutingAlias(next) {
		idx.watch(id, old.instanceID, prev)
	}
	if old.Index != next.Index {
		idx.watch(id, old.instanceID, old.Index)
	}
}

func (idx *credentialTargetIndex) keepPendingRechecks(old credentialTargetIndex, auths map[string]*Auth) {
	for id, check := range old.recheck {
		if check.instance == "" {
			continue
		}
		if current := auths[id]; current != nil && current.instanceID == check.instance {
			idx.watch(id, check.instance, check.selector)
		}
	}
}

// credentialTargetLocked returns the unique live match, or reports ambiguity.
// The caller holds m.mu for the entire lookup, eligibility check and clone.
func (d *credentialDirectory) credentialTargetLocked(selector string) (*Auth, bool) {
	var selected *Auth
	consider := func(a *Auth) bool {
		// The management index trims whitespace. The public selector has
		// always matched the exact Index or a normalized routing alias.
		if a == nil || a.Index != selector && CredentialRoutingAlias(a) != selector {
			return false
		}
		if selected != nil && selected.ID != a.ID {
			return true
		}
		selected = a
		return false
	}
	// Managers populated directly or only partially indexed must not accept
	// a unique hit while a second, unindexed credential shares the selector.
	idx := &d.indexes.targets
	if idx.incomplete || len(d.indexes.management) != len(d.records) || d.indexes.byIndex == nil {
		for _, a := range d.records {
			if consider(a) {
				return nil, true
			}
		}
		return selected, false
	}
	if id := idx.byAlias[selector]; id != "" {
		consider(d.records[id])
	}
	for _, ids := range [...]map[string]struct{}{
		d.indexes.byIndex[selector], idx.shared[selector],
		idx.possible[selector], idx.possible[anyTargetSelector],
	} {
		for id := range ids {
			if consider(d.records[id]) {
				return nil, true
			}
		}
	}
	return selected, false
}
