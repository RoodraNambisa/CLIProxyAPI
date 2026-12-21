package management

// A credential operation captures a coherent manager and routing generation
// at entry. Every file lookup, identity check, mutation and dependency walk
// in the operation must use this owner, even if SetAuthManager runs meanwhile.
// The handler supplies the existing file, config and notification adapters.
type credentialOperation struct {
	handler *Handler
	owner   routingOwner
}

func (h *Handler) credentialOperation() credentialOperation {
	return credentialOperation{handler: h, owner: h.routingSnapshot()}
}
