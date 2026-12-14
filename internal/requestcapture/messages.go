package requestcapture

// WantsBody lets a relay skip assembling messages that were never requested.
func (r *Record) WantsBody(direction string) bool {
	return r.live() && r.s.wants(direction+".body")
}

func (r *Record) ClientRequestWrite(data []byte) {
	if !r.live() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.closed.Load() && r.clientIn != nil {
		r.clientIn.write(data)
	}
}

// An omitted independent frame does not invalidate subsequent messages.
func (p *part) missing(n int, reason string) {
	if p == nil || reason == "not_selected" {
		return
	}
	p.info.Observed += int64(max(0, n))
	if p.info.Reason == "" {
		p.info.Reason = reason
	}
	p.info.Truncated = true
	p.r.gap(reason)
}

func (r *Record) clientGap(n int, reason string, input bool) {
	if !r.live() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() {
		return
	}
	if input {
		r.clientIn.missing(n, reason)
	} else {
		r.clientOut.missing(n, reason)
	}
}

func (r *Record) ClientRequestGap(n int, reason string) { r.clientGap(n, reason, true) }
func (r *Record) ClientWriteGap(n int, reason string)   { r.clientGap(n, reason, false) }
func (w *Send) gap(n int, reason string, input bool) {
	if w == nil || !w.r.live() {
		return
	}
	w.r.mu.Lock()
	defer w.r.mu.Unlock()
	if w.r.closed.Load() || w.ex.ended {
		return
	}
	if input {
		w.input.missing(n, reason)
	} else {
		w.output.missing(n, reason)
	}
}

func (w *Send) RequestGap(n int, reason string)  { w.gap(n, reason, true) }
func (w *Send) ResponseGap(n int, reason string) { w.gap(n, reason, false) }

// FrameBuffer leases a bounded scratch buffer to one relay frame. It has a
// separate lifetime: a clear or eviction must not release its reservation
// while the network reader is still using it.
func (r *Record) FrameBuffer(size int) ([]byte, func()) {
	if !r.live() || size <= 0 || size > 16<<10 {
		return nil, nil
	}
	s := r.s
	cost := int64(size + 64)
	if !s.reserve(cost, false) {
		return nil, nil
	}
	buf := make([]byte, 0, size)
	return buf, func() {
		if buf != nil {
			clear(buf[:cap(buf)])
			buf = nil
			s.release(cost)
		}
	}
}
