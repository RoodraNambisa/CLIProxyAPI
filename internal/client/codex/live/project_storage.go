package live

import (
	"bytes"
	"encoding/binary"
	"io"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// An archive index is an admission proof for this one instance. It holds
// neither a provider key nor the session ID, audio, transcript or tool input.
// Provider retention and availability remain independent of this bound.
const maxProjectArchiveAge = 30 * 24 * time.Hour

func (s *projectReferences) lookup(id string, owner callOwner) *projectReference {
	if !callIDPattern.MatchString(id) {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.items[liveSessionKey(id)]
	if r == nil || r.owner != owner || !time.Now().Before(r.expires) {
		return nil
	}
	return r
}

func (h *Handler) rememberStored(id string, call *liveCall) (*projectReference, error) {
	if !call.project.policy.stored {
		return nil, nil
	}
	if !callIDPattern.MatchString(id) {
		return nil, errCallIDConflict
	}
	ref := newProjectReference(id, call.owner, call.lease, call.project)
	if err := h.archive.put(ref, maxProjectArchiveAge); err != nil {
		return nil, err
	}
	return ref, nil
}

func (h *Handler) beginLiveStart(c *gin.Context, fork bool) (*handlerRuntime, *liveAdmission, callOwner, projectSource) {
	feature := projectLive
	if fork {
		feature = projectArchive
	}
	runtime, admission, owner := h.beginProject(c, feature)
	var src projectSource
	if admission != nil && fork {
		src.id = c.Param("session_id")
		src.ref = h.archive.lookup(src.id, owner)
		if src.ref == nil {
			liveSessionError(c, admission.ctx, 404, "live_source_not_found", "Stored session not found")
			admission.close()
			return nil, nil, owner, projectSource{}
		}
	}
	return runtime, admission, owner, src
}

func (h *Handler) HandleProjectForkWebsocket(c *gin.Context) { h.projectLiveSocket(c, true) }
func (h *Handler) HandleProjectForkWebRTC(c *gin.Context)    { h.projectLiveWebRTC(c, true) }

func (h *Handler) HandleProjectContent(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	p := h.projectRequest(c, projectArchive)
	if p == nil {
		return
	}
	defer p.finish()
	id := c.Param("session_id")
	ref := h.archive.lookup(id, p.owner)
	if ref == nil || c.Request.URL.RawQuery != "" {
		p.fail(c, 404, "live_source_not_found", "Stored session not found")
		return
	}
	// Download needs no permission to execute another delegated model.
	lease := p.acquire(c, auth.ProjectMediaRequest{AuthID: ref.authID, Instance: ref.instance, Model: ref.project.model})
	if lease == nil {
		return
	}
	defer lease.Close()
	resp, done := p.send(c, lease, projectHTTP{method: http.MethodGet, path: "/live/sessions/" + id + "/content", accept: "audio/wav", timeout: 15 * time.Minute})
	if resp == nil {
		return
	}
	defer done()
	var prefix [12]byte
	if _, err := io.ReadFull(resp.Body, prefix[:]); err != nil || resp.StatusCode != http.StatusOK || (!bytes.Equal(prefix[:4], []byte("RIFF")) && !bytes.Equal(prefix[:4], []byte("RF64"))) || binary.LittleEndian.Uint32(prefix[4:8]) < 4 || !bytes.Equal(prefix[8:], []byte("WAVE")) {
		p.fail(c, 502, "invalid_live_recording", "Provider did not return a WAV recording")
		return
	}
	if p.admission.commit() != nil || lease.Context().Err() != nil {
		p.fail(c, 503, "live_unavailable", "Recording is no longer available")
		return
	}
	c.Header("Content-Type", "audio/wav")
	c.Header("X-Content-Type-Options", "nosniff")
	c.Header("Content-Disposition", `attachment; filename="recording.wav"`)
	if _, err := io.Copy(c.Writer, io.MultiReader(bytes.NewReader(prefix[:]), resp.Body)); err != nil {
		c.Abort()
	}
}
