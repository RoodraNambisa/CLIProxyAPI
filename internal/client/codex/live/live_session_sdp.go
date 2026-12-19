package live

import (
	"slices"
	"strconv"
	"strings"

	"github.com/pion/sdp/v3"
)

// Parse signaling without opening a peer or gathering candidates in direct
// mode. An answer must correspond to the offer actually sent to that peer.
func parseLiveSDP(raw string, offer *sdp.SessionDescription) (*sdp.SessionDescription, bool) {
	if len(raw) > maxLiveSDP || !strings.HasPrefix(raw, "v=0") || strings.ContainsRune(raw, 0) {
		return nil, false
	}
	desc, _, direction, err := mediaVideoSection(raw)
	if err != nil || len(desc.MediaDescriptions) > 3 || (offer != nil && len(desc.MediaDescriptions) != len(offer.MediaDescriptions)) {
		return nil, false
	}
	seen := make(map[string]bool)
	mids := make(map[string]bool)
	for i, media := range desc.MediaDescriptions {
		kind := media.MediaName.Media
		mid, _ := media.Attribute(sdp.AttrKeyMID)
		if seen[kind] || mid == "" || mids[mid] || len(media.MediaName.Formats) > 128 ||
			media.MediaName.Port.Value <= 0 || media.MediaName.Port.Value > 65535 {
			return nil, false
		}
		seen[kind], mids[mid] = true, true
		var original *sdp.MediaDescription
		if offer != nil {
			original = offer.MediaDescriptions[i]
			originalMID, _ := original.Attribute(sdp.AttrKeyMID)
			if kind != original.MediaName.Media || originalMID != mid {
				return nil, false
			}
		}
		for _, key := range []string{"ice-ufrag", "ice-pwd", "fingerprint", "setup"} {
			value, present := media.Attribute(key)
			if !present {
				value, _ = desc.Attribute(key)
			}
			if strings.TrimSpace(value) == "" || (key == "setup" && offer != nil && value != "active" && value != "passive") {
				return nil, false
			}
		}
		switch kind {
		case "audio":
			audio := liveAudioDirection(desc, media)
			if audio == "" || !liveCodecAccepted(media, original) {
				return nil, false
			}
			if original != nil {
				before := liveAudioDirection(offer, original)
				if !liveAudioCompatible(before, audio) {
					return nil, false
				}
			}
		case "application":
			if !slices.Contains(media.MediaName.Protos, "SCTP") || !slices.Contains(media.MediaName.Formats, "webrtc-datachannel") {
				return nil, false
			}
		case "video":
			if offer == nil && direction != sdp.AttrKeySendOnly && direction != sdp.AttrKeySendRecv {
				return nil, false
			}
			if offer != nil && direction != sdp.AttrKeyRecvOnly {
				return nil, false
			}
			if !liveCodecAccepted(media, original) {
				return nil, false
			}
		default:
			return nil, false
		}
	}
	return desc, seen["audio"]
}

func liveAudioCompatible(offer, answer string) bool {
	switch offer {
	case sdp.AttrKeySendOnly:
		return answer == sdp.AttrKeyRecvOnly
	case sdp.AttrKeyRecvOnly:
		return answer == sdp.AttrKeySendOnly
	case sdp.AttrKeySendRecv:
		return answer == sdp.AttrKeySendOnly || answer == sdp.AttrKeyRecvOnly || answer == sdp.AttrKeySendRecv
	}
	return false
}

// Media direction overrides the session default. Live requires at least one
// active audio direction and a single unambiguous attribute at each level.
func liveAudioDirection(desc *sdp.SessionDescription, media *sdp.MediaDescription) string {
	direction := sdp.AttrKeySendRecv
	for _, attrs := range [][]sdp.Attribute{desc.Attributes, media.Attributes} {
		seen := false
		for _, attr := range attrs {
			switch attr.Key {
			case sdp.AttrKeySendOnly, sdp.AttrKeyRecvOnly, sdp.AttrKeySendRecv, sdp.AttrKeyInactive:
				if seen {
					return ""
				}
				direction, seen = attr.Key, true
			}
		}
	}
	if direction == sdp.AttrKeyInactive {
		return ""
	}
	return direction
}

// A browser may offer several H.264 profiles and RTX payloads. Check the
// negotiated m-line and its own payload map, never a global SDP substring.
func liveCodecAccepted(media, original *sdp.MediaDescription) bool {
	codecMap := func(m *sdp.MediaDescription) map[uint8]sdp.Codec {
		section := sdp.SessionDescription{MediaDescriptions: []*sdp.MediaDescription{m}}
		return section.GetCodecMap()
	}
	var offered map[uint8]sdp.Codec
	if original != nil {
		offered = codecMap(original)
	}
	codecs := codecMap(media)
	for _, format := range media.MediaName.Formats {
		pt, err := strconv.ParseUint(format, 10, 7)
		if err != nil || (original != nil && !slices.Contains(original.MediaName.Formats, format)) {
			continue
		}
		codec := codecs[uint8(pt)]
		if media.MediaName.Media == "audio" {
			if strings.EqualFold(codec.Name, "opus") && codec.ClockRate == 48000 &&
				(original == nil || strings.EqualFold(offered[uint8(pt)].Name, "opus")) {
				return true
			}
			continue
		}
		fmtp, ok := mediaH264Format(codec)
		if !ok {
			continue
		}
		if original == nil {
			return true
		}
		if before, valid := mediaH264Format(offered[uint8(pt)]); valid && liveH264AnswerCompatible(before, fmtp) {
			return true
		}
	}
	return false
}

// mediaH264Format normalizes the packetization mode and six hex digits.
// A direct encoder can negotiate a lower level within the same profile.
// The RTP relay separately pins both legs in mediaVideo.answerSDP.
func liveH264AnswerCompatible(offer, answer string) bool {
	if offer == answer {
		return true
	}
	mode, profile, _ := strings.Cut(offer, ";profile-level-id=")
	answerMode, answerProfile, _ := strings.Cut(answer, ";profile-level-id=")
	if mode != answerMode || len(profile) != 6 || len(answerProfile) != 6 || profile[:4] != answerProfile[:4] {
		return false
	}
	level, _ := strconv.ParseUint(answerProfile[4:], 16, 8)
	switch level {
	case 10, 11, 12, 13, 20, 21, 22, 30, 31, 32, 40, 41, 42, 50, 51, 52, 60, 61, 62:
		offered, _ := strconv.ParseUint(profile[4:], 16, 8)
		return level < offered
	default:
		return false
	}
}
