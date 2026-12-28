package registry

import "strings"

// A name can be a text and an audio model at the same time. Index just the
// audio registrations, so text selection needs no extra registry lock per key.
type realtimeRoutes struct {
	total, rtc, direct int
}

func realtimeSource(info *ModelInfo) CodexRealtimeCapability {
	if info == nil {
		return CodexRealtimeCapability{}
	}
	if info.UpstreamID != "" {
		return CodexRealtimeModel(info.UpstreamID)
	}
	return CodexRealtimeModel(info.ID)
}

func realtimeContribution(info *ModelInfo) (c realtimeRoutes) {
	if info != nil {
		model := realtimeSource(info)
		if model.ID != "" || info.Type == CodexRealtimeModelType || ProjectMediaModel(info.UpstreamID).Audio() || (info.UpstreamID == "" && ProjectMediaModel(info.ID).Audio()) {
			c.total = 1
		}
		if model.WebRTC {
			c.rtc = 1
		}
		if model.WebSocket {
			c.direct = 1
		}
	}
	return c
}

// All writers hold the registry lock. Publish each change in a single step,
// including metadata-only changes where the public name remains unchanged.
func (r *ModelRegistry) replaceRealtimeLocked(id string, old, next *ModelInfo) {
	before, after := realtimeContribution(old), realtimeContribution(next)
	if before == after {
		return
	}
	entry, _ := r.realtime.Load(id)
	counts, _ := entry.(realtimeRoutes)
	counts.total += after.total - before.total
	counts.rtc += after.rtc - before.rtc
	counts.direct += after.direct - before.direct
	if counts.total == 0 {
		r.realtime.Delete(id)
	} else {
		r.realtime.Store(id, counts)
	}
}

// RealtimeRoute reports the union before per-client authorization. A missing
// registration only gives protocol guidance. It never grants access.
func (r *ModelRegistry) RealtimeRoute(id string) (onlyRealtime, webRTC, direct bool) {
	bare := id[strings.LastIndexByte(id, '/')+1:]
	model := CodexRealtimeModel(bare)
	if _, hasAudio := r.realtime.Load(id); !hasAudio && model.ID == "" {
		return ProjectMediaModel(bare).Audio(), false, false
	}
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	if reg := r.models[id]; reg != nil && reg.Count > 0 {
		entry, _ := r.realtime.Load(id)
		counts, _ := entry.(realtimeRoutes)
		return counts.total == reg.Count, counts.rtc > 0, counts.direct > 0
	}
	return model.ID != "", model.WebRTC, model.WebSocket
}

// ClientRealtimeModel reads the published entry after exclusions, prefixing
// and alias collisions. Never recover excluded sources from a reverse alias.
func (r *ModelRegistry) ClientRealtimeModel(client, id string) CodexRealtimeCapability {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	return realtimeSource(r.clientModelInfos[client][id])
}

// ClientUsesRealtime excludes audio registrations from text selection even
// when other credentials publish a text model under the same public ID.
func (r *ModelRegistry) ClientUsesRealtime(client, id string) bool {
	if len(id) > 0 && id[len(id)-1] == ')' {
		if i := strings.LastIndexByte(id, '('); i >= 0 {
			id = strings.TrimSpace(id[:i])
		}
	}
	if _, ok := r.realtime.Load(id); !ok {
		return false
	}
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	return realtimeContribution(r.clientModelInfos[client][id]).total != 0
}
