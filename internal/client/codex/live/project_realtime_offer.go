package live

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"

	"github.com/gin-gonic/gin"
	"github.com/pion/sdp/v3"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type projectOffer struct {
	realtimeSelection
	session     json.RawMessage
	sdp         string
	description *sdp.SessionDescription
}

func readProjectOffer(req *http.Request, translate bool) (projectOffer, int) {
	var offer projectOffer
	kind, params, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
	if err != nil {
		return offer, 415
	}
	limited := &io.LimitedReader{R: req.Body, N: MaxLiveEnvelope + 1}
	switch kind {
	case "multipart/form-data":
		if params["boundary"] == "" {
			return offer, 400
		}
		reader := multipart.NewReader(limited, params["boundary"])
		for {
			part, e := reader.NextRawPart()
			if e == io.EOF {
				break
			}
			if e != nil || part.Header.Get("Content-Transfer-Encoding") != "" {
				return offer, 400
			}
			body, e := io.ReadAll(part)
			if e != nil || len(body) == 0 {
				return offer, 400
			}
			switch part.FormName() {
			case "session":
				if offer.session != nil {
					return offer, 400
				}
				offer.session = body
			case "sdp":
				if offer.sdp != "" {
					return offer, 400
				}
				offer.sdp = string(body)
			default:
				return offer, 400
			}
		}
	case "application/sdp":
		data, e := io.ReadAll(limited)
		if e != nil {
			return offer, 400
		}
		offer.sdp = string(data)
	default:
		return offer, 415
	}
	if limited.N == 0 || len(offer.sdp) > maxLiveSDP {
		return offer, 413
	}
	q, err := url.ParseQuery(req.URL.RawQuery)
	if err != nil {
		return offer, 400
	}
	var ok bool
	if offer.session == nil {
		offer.realtimeSelection, ok = selectProjectSocket(q, translate)
		if !ok {
			return offer, 400
		}
		offer.session = offer.defaultSession()
	} else {
		if len(q) > 0 {
			return offer, 400
		}
		offer.realtimeSelection, ok = selectProjectSession(offer.session, translate)
		if !ok {
			return offer, 400
		}
	}
	offer.description, ok = audioSDP(offer.sdp, nil)
	if !ok {
		return offer, 400
	}
	return offer, 0
}

func audioSDP(raw string, offer *sdp.SessionDescription) (*sdp.SessionDescription, bool) {
	desc, ok := parseLiveSDP(raw, offer)
	if !ok {
		return nil, false
	}
	for _, m := range desc.MediaDescriptions {
		if m.MediaName.Media == "video" {
			return nil, false
		}
	}
	return desc, true
}

func (s realtimeSelection) defaultSession() json.RawMessage {
	// Only registry constants can reach this path.
	m, _ := json.Marshal(s.model)
	switch s.protocol {
	case registry.RealtimeTranscription:
		return []byte(`{"type":"transcription","audio":{"input":{"transcription":{"model":` + string(m) + `}}}}`)
	case registry.RealtimeTranslation:
		return []byte(`{"model":` + string(m) + `}`)
	}
	return []byte(`{"type":"realtime","model":` + string(m) + `}`)
}

// The public conversation endpoint accepts a multipart session. Transcription
// and translation use a provider token scoped to the session and raw SDP.
// No grant is issued before SDP validation, relay setup and model checks.
func (p *projectRequest) exchangeRealtimeSDP(c *gin.Context, l *auth.CodexLiveLease, o projectOffer) (id, answer string, status int) {
	req := projectHTTP{method: http.MethodPost, path: o.path() + "/calls", accept: "application/sdp", timeout: projectStartupTimeout}
	var buf bytes.Buffer
	if o.protocol == registry.RealtimeConversation {
		w := multipart.NewWriter(&buf)
		if w.WriteField("sdp", o.sdp) != nil || w.WriteField("session", string(o.session)) != nil || w.Close() != nil {
			p.fail(c, 500, "invalid_realtime_request", "Cannot encode SDP")
			return
		}
		req.contentType = w.FormDataContentType()
	} else {
		data, err := json.Marshal(struct {
			Session json.RawMessage `json:"session"`
			Expiry  map[string]int  `json:"expires_after"`
		}{o.session, map[string]int{"seconds": 30}})
		if err != nil {
			p.fail(c, 400, "invalid_realtime_request", "Cannot encode session")
			return
		}
		grant, ok := p.issueProjectSecret(c, l, o.realtimeSelection, data)
		if !ok {
			return
		}
		req.temporary = grant.Value
		req.contentType = "application/sdp"
		buf.WriteString(o.sdp)
	}
	req.body = bytes.NewReader(buf.Bytes())
	resp, done := p.send(c, l, req)
	if resp == nil {
		return
	}
	defer done()
	id = callIDFromLocation(resp.Header.Get("Location"))
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxLiveSDP+1))
	kind, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if len(data) > maxLiveSDP || err != nil || kind != "application/sdp" || resp.StatusCode != 201 && resp.StatusCode != 200 ||
		(id == "" && (resp.Header.Get("Location") != "" || o.protocol == registry.RealtimeConversation)) {
		p.fail(c, 502, "invalid_realtime_answer", "Expected an SDP answer and a valid call reference")
		return id, "", 0
	}
	return id, string(data), resp.StatusCode
}

func (p *projectRequest) prepareRealtimeRelay(c *gin.Context, l *auth.CodexLiveLease, offer *projectOffer) (*pionMediaSession, bool) {
	if p.media == nil {
		p.fail(c, 503, "realtime_media_unavailable", "Media relay unavailable")
		return nil, false
	}
	proxy := l.CloneAuth().EffectiveProxyURL()
	if proxy == "" {
		proxy = p.mediaProxyURL
	}
	media, upstream, err := p.media.NewLiveSession(p.ctx, l.Context(), offer.sdp, proxy, p.maxVideoKbps)
	if err != nil {
		if errors.Is(err, errMediaInvalidOffer) {
			p.fail(c, 400, "invalid_realtime_offer", "Unsupported relay SDP")
		} else {
			p.fail(c, 503, "realtime_media_unavailable", "Cannot start the media relay")
		}
		return nil, false
	}
	desc, ok := audioSDP(upstream, nil)
	if !ok {
		_ = media.Close()
		p.fail(c, 503, "realtime_media_unavailable", "Invalid relay SDP")
		return nil, false
	}
	offer.sdp, offer.description = upstream, desc
	return media, true
}
