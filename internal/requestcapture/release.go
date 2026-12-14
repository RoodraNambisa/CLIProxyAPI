package requestcapture

// ReleaseSource includes both real and log-only controllers. Registration can
// synchronously invoke the callback if the business layer released it already.
type ReleaseSource interface{ RegisterReleaseCallback(func([]byte)) func() }

func (r *Record) BindRelease(ctrl ReleaseSource) {
	if r == nil || ctrl == nil || r.closed.Load() {
		return
	}
	r.mu.Lock()
	if r.closed.Load() {
		r.mu.Unlock()
		return
	}
	r.binding++
	generation := r.binding
	previous := r.unregister
	r.unregister = nil
	r.mu.Unlock()
	if previous != nil {
		previous()
	}
	remove := ctrl.RegisterReleaseCallback(func([]byte) { r.releasePending(generation) })
	r.mu.Lock()
	if r.binding != generation || r.closed.Load() {
		r.mu.Unlock()
		remove()
		return
	}
	r.unregister = remove
	r.mu.Unlock()
}

func (r *Record) releasePending(generation uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if generation != r.binding || r.dead {
		return
	}
	r.released = true
	for _, p := range r.parts {
		if !p.requestBody() || p.done && !p.info.Processing {
			continue
		}
		p.revoke("released")
	}
}

func (p *part) requestBody() bool {
	return p.info.Kind == ClientRequest+".body" || p.info.Kind == UpstreamRequest+".body"
}

// A completed sanitized preview can outlive the business request. Pending
// request bodies stay attached to the release controller until processed.
func (r *Record) detachRelease() {
	if !r.closed.Load() || r.unregister == nil {
		return
	}
	for _, p := range r.parts {
		if p.requestBody() && p.info.Processing {
			return
		}
	}
	r.unregister()
	r.unregister = nil
}

func (r *Record) cancelUnprocessed() {
	for _, p := range r.parts {
		if len(p.raw) != 0 || p.info.Processing {
			p.revoke("stopped")
		}
	}
}

func (p *part) revoke(reason string) {
	p.omit(reason)
	p.revoked = true
	p.r.s.returnQueue(p.pendingCount, p.pendingBytes)
	p.r.free(p.pendingBytes)
	p.pendingCount, p.pendingBytes = 0, 0
	p.head, p.tail = nil, nil
	p.info.Processing = false
}
