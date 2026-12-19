package live

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

var errMediaVideoBandwidth = errors.New("realtime video exceeded the session bandwidth limit")

type mediaVideo struct {
	codec     webrtc.RTPCodecParameters
	clientMID string
	clientPT  webrtc.PayloadType
	maxKbps   int
	upstream  *webrtc.RTPTransceiver
	track     *webrtc.TrackLocalStaticRTP
	claimed   atomic.Bool
	ready     chan struct{}
	connected sync.Once
}

func (s *pionMediaSession) installVideoTrack() error {
	v := s.video
	var receiver *webrtc.RTPTransceiver
	for _, tr := range s.downstream.GetTransceivers() {
		if tr.Kind() == webrtc.RTPCodecTypeVideo && tr.Mid() == v.clientMID && tr.Direction() == webrtc.RTPTransceiverDirectionRecvonly {
			receiver = tr
			break
		}
	}
	if receiver == nil {
		return errMediaInvalidOffer
	}
	clientCodec := v.codec
	clientCodec.PayloadType = v.clientPT
	if err := receiver.SetCodecPreferences([]webrtc.RTPCodecParameters{clientCodec}); err != nil {
		return errors.Join(errMediaInvalidOffer, err)
	}
	track, err := webrtc.NewTrackLocalStaticRTP(v.codec.RTPCodecCapability, "video", "codex-live")
	if err != nil {
		return err
	}
	tr, err := s.upstream.AddTransceiverFromTrack(track, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionSendonly})
	if err != nil {
		return err
	}
	v.track, v.upstream = track, tr
	return nil
}

func (s *pionMediaSession) startVideo(source *webrtc.TrackRemote) {
	v := s.video
	if !v.claimed.CompareAndSwap(false, true) || !strings.EqualFold(source.Codec().MimeType, webrtc.MimeTypeH264) {
		go s.fail(errors.New("unexpected realtime video source"))
		return
	}
	s.run(func() { s.videoFeedback(uint32(source.SSRC())) })
	s.run(func() {
		// A Pion write before SRTP is ready may silently discard the first IDR.
		select {
		case <-s.ctx.Done():
			return
		case <-v.ready:
		}
		if err := v.forward(source); err != nil && s.ctx.Err() == nil {
			go s.fail(err)
		}
	})
}

// One reader owns this bucket. Allow one second of burst for keyframes, then
// fail the session on overrun instead of dropping fragments or queuing frames.
type mediaVideoBudget struct {
	rate, available float64
	last            time.Time
}

func newMediaVideoBudget(kbps int) mediaVideoBudget {
	rate := float64(kbps) * 125
	return mediaVideoBudget{rate: rate, available: rate}
}

func (b *mediaVideoBudget) take(now time.Time, size int) bool {
	if !b.last.IsZero() {
		b.available = min(b.rate, b.available+now.Sub(b.last).Seconds()*b.rate)
	}
	b.last = now
	if float64(size) > b.available {
		return false
	}
	b.available -= float64(size)
	return true
}

func (v *mediaVideo) forward(source *webrtc.TrackRemote) error {
	budget := newMediaVideoBudget(v.maxKbps)
	buffer := make([]byte, 2048)
	var packet rtp.Packet
	for {
		n, _, err := source.Read(buffer)
		if err != nil {
			return &mediaSessionError{stage: "read realtime video RTP", cause: err}
		}
		if !budget.take(time.Now(), n) {
			return errMediaVideoBandwidth
		}
		if err := packet.Unmarshal(buffer[:n]); err != nil {
			return &mediaSessionError{stage: "decode realtime video RTP", cause: err}
		}
		if packet.PayloadType != uint8(v.clientPT) {
			return errors.New("unexpected realtime video RTP payload type")
		}
		// Only SSRC and payload type are remapped by TrackLocalStaticRTP.
		// Extension IDs are local to each peer. Keep marker, timestamp, sequence
		// number and the original H.264 payload, including fragmented NAL units.
		packet.Extension, packet.ExtensionProfile, packet.Extensions = false, 0, packet.Extensions[:0]
		if err := v.track.WriteRTP(&packet); err != nil {
			return &mediaSessionError{stage: "write realtime video RTP", cause: err}
		}
	}
}

// Pion handles NACKs independently on each leg. Route only keyframe requests
// to the client encoder, using the SSRC from its own SRTP session.
func (s *pionMediaSession) videoFeedback(clientSSRC uint32) {
	sender := s.video.upstream.Sender()
	upstreamSSRC := uint32(sender.GetParameters().Encodings[0].SSRC)
	for {
		packets, _, err := sender.ReadRTCP()
		if err != nil {
			if s.ctx.Err() == nil {
				go s.fail(&mediaSessionError{stage: "read realtime video feedback", cause: err})
			}
			return
		}
		var requests []rtcp.Packet
		for _, packet := range packets {
			switch p := packet.(type) {
			case *rtcp.PictureLossIndication:
				if p.MediaSSRC == upstreamSSRC {
					requests = append(requests, &rtcp.PictureLossIndication{MediaSSRC: clientSSRC})
				}
			case *rtcp.FullIntraRequest:
				for _, entry := range p.FIR {
					if entry.SSRC == upstreamSSRC {
						requests = append(requests, &rtcp.FullIntraRequest{FIR: []rtcp.FIREntry{{SSRC: clientSSRC, SequenceNumber: entry.SequenceNumber}}})
						break
					}
				}
			}
		}
		if len(requests) > 0 {
			if err := s.downstream.WriteRTCP(requests); err != nil {
				go s.fail(&mediaSessionError{stage: "write realtime video feedback", cause: err})
				return
			}
		}
	}
}
