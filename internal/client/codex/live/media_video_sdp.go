package live

import (
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"
)

// Parse codecs within the video section only. Bundled media can use different
// payload mappings, and an rtpmap outside the m-line is not an offered codec.
func mediaVideoSection(raw string) (*sdp.SessionDescription, *sdp.MediaDescription, string, error) {
	var desc sdp.SessionDescription
	if err := desc.UnmarshalString(raw); err != nil {
		return nil, nil, "", err
	}
	var video *sdp.MediaDescription
	var direction string
	for _, media := range desc.MediaDescriptions {
		if media.MediaName.Media != "video" {
			continue
		}
		if video != nil || media.MediaName.Port.Value == 0 {
			return nil, nil, "", errors.New("realtime video requires one active video section")
		}
		if len(media.MediaName.Formats) > 128 {
			return nil, nil, "", errors.New("too many realtime video payload types")
		}
		video = media
		for _, attr := range media.Attributes {
			switch attr.Key {
			case sdp.AttrKeySendOnly, sdp.AttrKeySendRecv, sdp.AttrKeyRecvOnly, sdp.AttrKeyInactive:
				if direction != "" {
					return nil, nil, "", errors.New("conflicting realtime video directions")
				}
				direction = attr.Key
			case "ssrc-group":
				if !strings.HasPrefix(attr.Value, "SIM ") {
					continue
				}
				fallthrough
			case "simulcast", "rid":
				return nil, nil, "", errors.New("realtime video does not support simulcast")
			}
		}
	}
	return &desc, video, direction, nil
}

// Pin the same format on both legs. Pion can fall back to a MIME-only match
// across incompatible H.264 packetization modes, which cannot be relayed as RTP.
func mediaH264Format(codec sdp.Codec) (string, bool) {
	if !strings.EqualFold(codec.Name, "H264") || codec.ClockRate != 90000 || codec.EncodingParameters != "" {
		return "", false
	}
	var mode, profile string
	for param := range strings.SplitSeq(codec.Fmtp, ";") {
		key, value, _ := strings.Cut(strings.TrimSpace(param), "=")
		switch strings.ToLower(strings.TrimSpace(key)) {
		case "packetization-mode":
			value = strings.TrimSpace(value)
			if mode != "" || (value != "0" && value != "1") {
				return "", false
			}
			mode = value
		case "profile-level-id":
			value = strings.TrimSpace(value)
			if profile != "" || len(value) != 6 {
				return "", false
			}
			if _, err := strconv.ParseUint(value, 16, 24); err != nil {
				return "", false
			}
			profile = ";profile-level-id=" + strings.ToLower(value)
		}
	}
	if mode == "" {
		mode = "0"
	}
	return "packetization-mode=" + mode + profile, true
}

func mediaVideoOffer(raw string, maxKbps int) (*mediaVideo, error) {
	desc, media, direction, err := mediaVideoSection(raw)
	if err != nil {
		return nil, err
	}
	return selectMediaVideo(desc, media, direction, maxKbps)
}

func selectMediaVideo(desc *sdp.SessionDescription, media *sdp.MediaDescription, direction string, maxKbps int) (*mediaVideo, error) {
	if media == nil {
		return nil, nil
	}
	mid, _ := media.Attribute(sdp.AttrKeyMID)
	if mid == "" || (direction != sdp.AttrKeySendOnly && direction != sdp.AttrKeySendRecv) {
		return nil, errors.New("client must offer a sending video track with a MID")
	}
	section := sdp.SessionDescription{MediaDescriptions: []*sdp.MediaDescription{media}}
	codecs := section.GetCodecMap()
	var selected string
	var payload webrtc.PayloadType
	for _, format := range media.MediaName.Formats {
		pt, errPT := strconv.ParseUint(format, 10, 7)
		if errPT != nil || pt == 0 {
			continue
		}
		fmtp, ok := mediaH264Format(codecs[uint8(pt)])
		if !ok {
			continue
		}
		// Prefer non-interleaved H.264 so large NAL units can use FU-A.
		nonInterleaved := strings.HasPrefix(fmtp, "packetization-mode=1")
		if selected == "" || nonInterleaved {
			selected, payload = fmtp, webrtc.PayloadType(pt)
		}
		if nonInterleaved {
			break
		}
	}
	if selected == "" {
		return nil, errors.New("client must offer H.264/90000 with packetization mode 0 or 1")
	}
	for _, other := range desc.MediaDescriptions {
		if other.MediaName.Media == "audio" && slices.Contains(other.MediaName.Formats, strconv.Itoa(int(payload))) {
			return nil, errors.New("audio and video must use distinct RTP payload types")
		}
	}
	return &mediaVideo{
		clientMID: mid, clientPT: payload, maxKbps: maxKbps, ready: make(chan struct{}),
		codec: webrtc.RTPCodecParameters{
			PayloadType: 102,
			RTPCodecCapability: webrtc.RTPCodecCapability{
				MimeType: webrtc.MimeTypeH264, ClockRate: 90000, SDPFmtpLine: selected,
				RTCPFeedback: []webrtc.RTCPFeedback{{Type: "ccm", Parameter: "fir"}, {Type: "nack"}, {Type: "nack", Parameter: "pli"}},
			},
		},
	}, nil
}

func (v *mediaVideo) answerSDP(raw string, downstream bool) (string, error) {
	desc, media, direction, err := mediaVideoSection(raw)
	if err != nil {
		return "", err
	}
	if media == nil || direction != sdp.AttrKeyRecvOnly {
		return "", errors.New("realtime video answer must accept a receive-only track")
	}
	mid, pt := v.upstream.Mid(), v.codec.PayloadType
	if downstream {
		mid, pt = v.clientMID, v.clientPT
	}
	actualMID, _ := media.Attribute(sdp.AttrKeyMID)
	if actualMID != mid || len(media.MediaName.Formats) != 1 || media.MediaName.Formats[0] != strconv.Itoa(int(pt)) {
		return "", errors.New("realtime video answer changed the track or payload type")
	}
	section := sdp.SessionDescription{MediaDescriptions: []*sdp.MediaDescription{media}}
	fmtp, ok := mediaH264Format(section.GetCodecMap()[uint8(pt)])
	if !ok || fmtp != v.codec.SDPFmtpLine {
		return "", errors.New("incompatible realtime H.264 answer")
	}
	if !downstream {
		return raw, nil
	}
	// Signal the budget only to the sending client. Pion requires its exact
	// generated SDP for SetLocalDescription, so add the hints after gathering.
	media.Bandwidth = []sdp.Bandwidth{
		{Type: "AS", Bandwidth: uint64(v.maxKbps)},
		{Type: "TIAS", Bandwidth: uint64(v.maxKbps) * 1000},
	}
	encoded, err := desc.Marshal()
	return string(encoded), err
}
