package management

import (
	"errors"
	"net/http"
	"sort"
	"strings"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (operation *authDependencyDeleteContext) dependencyGraph() (*coreauth.ChatGPTWebDependencyGraph, error) {
	if operation == nil || operation.files.handler == nil || operation.root == nil {
		return nil, errors.New("managed auth root is unavailable")
	}
	if !operation.dependencyLoaded {
		operation.loadDependencySnapshot(false)
	}
	if operation.dependencyErr != nil {
		return nil, operation.dependencyErr
	}
	if operation.dependencyIndexed && (operation.cachedGraph == nil || operation.dependencyDirty) {
		graph, complete := operation.files.owner.manager.ChatGPTWebDependencyIndexSnapshot()
		if complete {
			operation.cachedGraph = graph
			operation.dependencyDirty = false
			return graph, nil
		}
		operation.dependencyIndexed = false
		operation.dependencyLoaded = false
		operation.loadDependencySnapshot(false)
		if operation.dependencyErr != nil {
			return nil, operation.dependencyErr
		}
	}
	if operation.cachedGraph == nil || operation.dependencyDirty {
		auths := make([]*coreauth.Auth, 0, len(operation.dependencyByID))
		for _, auth := range operation.dependencyByID {
			auths = append(auths, auth)
		}
		operation.cachedGraph = coreauth.BuildChatGPTWebDependencyGraph(auths)
		operation.dependencyDirty = false
	}
	return operation.cachedGraph, nil
}

func (operation *authDependencyDeleteContext) sourceByUID(uid string) (*coreauth.Auth, bool, error) {
	if operation != nil && !operation.dependencyAuthoritative && operation.files.handler != nil && operation.files.owner.manager != nil {
		source, ambiguous, complete := operation.files.owner.manager.ChatGPTWebSourceByCredentialUID(uid)
		if complete {
			return source, ambiguous, nil
		}
	}
	graph, errGraph := operation.dependencyGraph()
	if errGraph != nil {
		return nil, false, errGraph
	}
	source, ambiguous := graph.SourceByUID(uid)
	return source, ambiguous, nil
}

func (operation *authDependencyDeleteContext) dependentsForSource(source *coreauth.Auth) ([]*coreauth.Auth, bool, error) {
	if operation != nil && !operation.dependencyAuthoritative && operation.files.handler != nil && operation.files.owner.manager != nil {
		dependents, ambiguous, complete := operation.files.owner.manager.ChatGPTWebDependentsForSource(source)
		if complete {
			return dependents, ambiguous, nil
		}
	}
	graph, errGraph := operation.dependencyGraph()
	if errGraph != nil {
		return nil, false, errGraph
	}
	dependents, ambiguous := graph.DependentsForSource(source)
	return dependents, ambiguous, nil
}

func (operation *authDependencyDeleteContext) ensureAuthoritativeDependencySnapshot() error {
	if operation == nil || operation.files.handler == nil || operation.root == nil {
		return errors.New("managed auth root is unavailable")
	}
	if !operation.dependencyLoaded || !operation.dependencyAuthoritative {
		operation.loadDependencySnapshot(true)
	}
	return operation.dependencyErr
}

func (operation *authDependencyDeleteContext) loadDependencySnapshot(authoritative bool) {
	operation.dependencyLoaded = true
	operation.dependencyIndexed = false
	operation.dependencyAuthoritative = authoritative
	operation.cachedGraph = nil
	operation.dependencyErr = nil
	operation.dependencyByID = make(map[string]*coreauth.Auth)
	operation.dependencyNameIDs = make(map[string]string)
	operation.indexRuntimeAuths()
	if operation.files.owner.manager != nil {
		if graph, complete := operation.files.owner.manager.ChatGPTWebDependencyIndexSnapshot(); complete && !authoritative {
			operation.cachedGraph = graph
			operation.dependencyIndexed = true
			operation.dependencyDirty = false
			return
		}
		if authoritative {
			// Destructive dependency checks must observe direct persistence-store
			// mutations made after the latest indexed snapshot.
			operation.files.owner.manager.MarkChatGPTWebDependencyIndexDirty()
		}
		auths, errList := operation.files.owner.manager.PersistedAuthSnapshot(operation.ctx)
		if errList != nil {
			operation.dependencyErr = errList
			return
		}
		if graph, complete := operation.files.owner.manager.ChatGPTWebDependencyIndexSnapshot(); complete && !authoritative {
			operation.cachedGraph = graph
			operation.dependencyIndexed = true
			operation.dependencyDirty = false
			return
		}
		for _, auth := range auths {
			if auth != nil && strings.TrimSpace(auth.ID) != "" {
				operation.addDependencyAuth(auth, true)
			}
		}
		for _, auth := range operation.files.owner.manager.AuthsForProviders("codex", "chatgpt-web") {
			if auth == nil || strings.TrimSpace(auth.ID) == "" {
				continue
			}
			if _, persisted := operation.dependencyByID[auth.ID]; !persisted {
				operation.addDependencyAuth(auth, false)
			}
		}
	}
	names, errList := listAllManageableAuthFileNamesAtRoot(operation.root, operation.authDir)
	if errList != nil {
		operation.dependencyErr = errList
		return
	}
	for _, name := range names {
		key := managedAuthNameKey(name)
		if _, indexed := operation.dependencyNameIDs[key]; indexed {
			continue
		}
		data, _, path, errRead := readManagedAuthFileAtRoot(operation.root, operation.authDir, name)
		if errRead != nil {
			operation.dependencyErr = errRead
			return
		}
		if coreauth.IsRetiredGeminiCLIAuthFileData(data) {
			continue
		}
		auth, errBuild := operation.files.buildAuthFromFileData(path, data)
		if errBuild != nil {
			operation.dependencyErr = errBuild
			return
		}
		coreauth.SetSourceHashAttribute(auth, data)
		if authoritative := operation.dependencyByID[auth.ID]; authoritative != nil {
			operation.dependencyNameIDs[key] = authoritative.ID
		} else {
			operation.addDependencyAuth(auth, false)
			operation.dependencyNameIDs[key] = auth.ID
		}
		if _, cached := operation.authLookupDone[key]; !cached {
			operation.authByName[key] = auth
			operation.authLookupDone[key] = struct{}{}
		}
	}
	operation.dependencyDirty = true
}

func (operation *authDependencyDeleteContext) addDependencyAuth(auth *coreauth.Auth, replace bool) {
	if operation == nil || auth == nil {
		return
	}
	id := strings.TrimSpace(auth.ID)
	if id == "" {
		return
	}
	if _, exists := operation.dependencyByID[id]; exists && !replace {
		return
	}
	operation.dependencyByID[id] = auth
	if name, managed := operation.files.handler.managedAuthNameForAuthAtRoot(operation.root, operation.lexicalAuthDir, operation.authDir, auth); managed {
		operation.dependencyNameIDs[managedAuthNameKey(name)] = id
	}
}

func (operation *authDependencyDeleteContext) updateManagedAuth(name string, auth *coreauth.Auth) {
	if operation == nil || auth == nil {
		return
	}
	operation.indexRuntimeAuths()
	key := managedAuthNameKey(name)
	operation.runtimeByName[key] = auth
	operation.runtimeByID[auth.ID] = auth
	operation.authByName[key] = auth
	operation.authLookupDone[key] = struct{}{}
	if !operation.dependencyLoaded || operation.dependencyErr != nil {
		return
	}
	operation.dependencyByID[auth.ID] = auth
	operation.dependencyNameIDs[key] = auth.ID
	operation.dependencyDirty = true
}

func (operation *authDependencyDeleteContext) recordDeletedAuth(name string, auth *coreauth.Auth) {
	if operation == nil {
		return
	}
	operation.indexRuntimeAuths()
	key := managedAuthNameKey(name)
	cached := operation.runtimeByName[key]
	id := ""
	if cached != nil {
		id = cached.ID
	}
	if auth != nil && strings.TrimSpace(auth.ID) != "" {
		id = auth.ID
	}
	if id == "" && operation.dependencyLoaded {
		id = operation.dependencyNameIDs[key]
	}
	delete(operation.runtimeByName, key)
	delete(operation.authByName, key)
	operation.authLookupDone[key] = struct{}{}
	operation.removeDependencyAuthByID(id)
}

func (operation *authDependencyDeleteContext) removeDependencyAuthByID(id string) {
	if operation == nil {
		return
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return
	}
	delete(operation.runtimeByID, id)
	for name, auth := range operation.runtimeByName {
		if auth != nil && auth.ID == id {
			delete(operation.runtimeByName, name)
			delete(operation.authByName, name)
			operation.authLookupDone[name] = struct{}{}
		}
	}
	if !operation.dependencyLoaded || operation.dependencyErr != nil {
		return
	}
	delete(operation.dependencyByID, id)
	for name, currentID := range operation.dependencyNameIDs {
		if currentID == id {
			delete(operation.dependencyNameIDs, name)
		}
	}
	operation.dependencyDirty = true
}

func (operation *authDependencyDeleteContext) retain(name string, source *coreauth.Auth, dependents []*coreauth.Auth) {
	dependentNames := make([]string, 0, len(dependents))
	for _, dependent := range dependents {
		if dependentName, ok := operation.files.handler.managedAuthNameForAuthAtRoot(operation.root, operation.lexicalAuthDir, operation.authDir, dependent); ok {
			dependentNames = append(dependentNames, dependentName)
		} else if dependent != nil {
			dependentNames = append(dependentNames, dependent.ID)
		}
	}
	sort.Strings(dependentNames)
	retainedName, retainedAuth, status, errRetain := operation.files.retainCodexAuthAtRoot(operation.ctx, operation.root, operation.authDir, name, source)
	if errRetain != nil {
		operation.fail(name, status, errRetain)
		return
	}
	operation.updateManagedAuth(retainedName, retainedAuth)
	operation.result.retained = append(operation.result.retained, retainedCodexAuthResult{
		Name:           retainedName,
		DependentCount: len(dependentNames),
		DependentNames: dependentNames,
	})
}

func (operation *authDependencyDeleteContext) fail(name string, status int, err error) {
	if status <= 0 {
		status = http.StatusInternalServerError
	}
	operation.result.failed = append(operation.result.failed, gin.H{"name": name, "status": status, "error": err.Error()})
}
