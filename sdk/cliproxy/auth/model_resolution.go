package auth

// modelLookup is the read side of one model decision. The same snapshot
// supplies OAuth aliases, channel definitions and capabilities to request
// planning, retry state and response projection.
type modelLookup struct {
	snapshot *modelRoutingSnapshot
	models   protocolModels
}

// Only execution planning may advance a model pool. The preview receives a modelLookup.
type modelResolver struct {
	modelLookup
	rotation *modelPoolRotation
}

func (m *Manager) modelResolver(snapshots ...*modelRoutingSnapshot) modelResolver {
	resolver := modelResolver{modelLookup: modelLookup{snapshot: m.modelRoutingForAttempt(snapshots)}}
	if m != nil {
		resolver.models = m.models
		resolver.rotation = &m.rotation
	}
	return resolver
}

// Caller holds Manager.mu. Refreshing credentials must not discard an
// independently installed SDK alias table or resurrect a stale version.
func (m *Manager) publishCredentialModelsLocked(next *modelRoutingSnapshot) {
	next.oauth = m.loadModelRouting().oauth
	m.modelRoutes.Store(next)
}
