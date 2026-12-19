package live

import (
	"errors"

	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"
)

// The upstream offer has the client's audio direction. The final answer can
// narrow sendrecv to a single path, so bind forwarding only after the answer.
type liveRelayAudio struct {
	offer  string
	uplink *webrtc.TrackLocalStaticRTP
}

// Pion reads direction from the media section only. Materialize an inherited
// or default direction on the relay's private copy of either remote SDP.
func liveRelayDescription(raw string, desc *sdp.SessionDescription) (string, string, bool, error) {
	var audio *sdp.MediaDescription
	events := false
	for _, media := range desc.MediaDescriptions {
		switch media.MediaName.Media {
		case "audio":
			if audio != nil {
				return "", "", false, errMediaInvalidOffer
			}
			audio = media
		case "application":
			events = true
		}
	}
	if audio == nil || audio.MediaName.Port.Value <= 0 {
		return "", "", false, errMediaInvalidOffer
	}
	direction := liveAudioDirection(desc, audio)
	if direction == "" {
		return "", "", false, errMediaInvalidOffer
	}
	if _, explicit := audio.Attribute(direction); !explicit {
		audio.WithPropertyAttribute(direction)
		encoded, err := desc.Marshal()
		if err != nil {
			return "", "", false, err
		}
		raw = string(encoded)
	}
	return raw, direction, events, nil
}

func (s *pionMediaSession) offerLiveAudio() error {
	direction := webrtc.NewRTPTransceiverDirection(s.liveAudio.offer)
	if direction == webrtc.RTPTransceiverDirectionRecvonly {
		_, err := s.upstream.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio, webrtc.RTPTransceiverInit{Direction: direction})
		return err
	}
	track, err := s.addAudioSender(s.upstream, direction)
	if err == nil {
		s.liveAudio.uplink = track
	}
	return err
}

func (s *pionMediaSession) acceptLiveAudio(answer string) (string, string, error) {
	var desc sdp.SessionDescription
	if err := desc.UnmarshalString(answer); err != nil {
		return "", "", err
	}
	normalized, direction, events, err := liveRelayDescription(answer, &desc)
	if err != nil || !liveAudioCompatible(s.liveAudio.offer, direction) || events != (s.downToUp != nil) {
		return "", "", errors.New("incompatible Live audio or data channel answer")
	}
	uplink := s.liveAudio.uplink
	var downlink *webrtc.TrackLocalStaticRTP
	if direction == sdp.AttrKeySendOnly {
		uplink = nil
	}
	if direction != sdp.AttrKeyRecvOnly {
		downlink, err = s.addAudioSender(s.downstream, webrtc.RTPTransceiverDirectionSendrecv)
		if err != nil {
			return "", "", err
		}
	}
	s.bindMediaTracks(downlink, uplink)
	return normalized, direction, nil
}

// Adding a sender to a sendrecv offer gives Pion a sendrecv transceiver.
// It has no direction setter. Narrow only the wire answer after Pion has
// installed its own SDP. The unused forwarding path was never bound.
func liveDownstreamAudio(raw, negotiated string) (string, error) {
	var desc sdp.SessionDescription
	if err := desc.UnmarshalString(raw); err != nil {
		return "", err
	}
	for _, media := range desc.MediaDescriptions {
		if media.MediaName.Media != "audio" {
			continue
		}
		direction := liveAudioDirection(&desc, media)
		if direction == negotiated {
			return raw, nil
		}
		if direction == sdp.AttrKeySendRecv && negotiated == sdp.AttrKeySendOnly {
			for i, attr := range media.Attributes {
				if attr.Key == direction {
					media.Attributes[i].Key = negotiated
					encoded, err := desc.Marshal()
					return string(encoded), err
				}
			}
		}
	}
	return "", errors.New("downstream audio direction does not match the Live answer")
}
