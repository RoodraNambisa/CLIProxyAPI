// Package codexaudio adapts inline ADTS recordings for the Codex Responses
// audio input. It changes the container, never the encoded audio samples.
package codexaudio

import (
	"context"
	"encoding/base64"
	"errors"
	"math"
	"strings"
	"unsafe"
)

var (
	errFrames = errors.New("Invalid or truncated ADTS audio. Export the complete recording as M4A or WAV and try again.")
	errFormat = errors.New("Unsupported or changing ADTS audio format. Export the recording as AAC-LC in M4A or as WAV.")
	errLimit  = errors.New("Inline ADTS audio exceeds the conversion limit. Split the recording into smaller attachments.")
)

// The v0 movie and audio sample entry use 32-bit duration and 16.16 rate.
// Keep the per-request decoded budget consistent with inline video audio.
const (
	maxAudioBytes   = 64 << 20
	samplesPerFrame = 1024
	maxFrames       = math.MaxUint32 / samplesPerFrame
)

type track struct {
	index, channels byte
	rate            uint32
	sizes           []uint16
}

func adtsHeader(b []byte) bool {
	// Twelve sync bits and zero layer bits. In particular, skip MP3 frames.
	return len(b) >= 2 && b[0] == 0xff && b[1]&0xf6 == 0xf0
}

// Only a matching byte signature activates local conversion. A real MP4
// or another codec incurs no full decode and retains its original URL.
func decodeTrack(ctx context.Context, encoded string, remaining *int) ([]byte, error) {
	if !strings.HasPrefix(encoded, "//") || len(encoded) < 4 {
		return nil, nil
	}
	// The data URI belongs to the immutable request. Decode into owned
	// storage and do not retain the source beyond this call.
	src := unsafe.Slice(unsafe.StringData(encoded), len(encoded))
	var magic [3]byte
	if n, _ := base64.StdEncoding.Decode(magic[:], src[:4]); !adtsHeader(magic[:n]) {
		return nil, nil
	}
	enc := base64.StdEncoding
	if len(src)%4 != 0 {
		enc = base64.RawStdEncoding
	}
	size := enc.DecodedLen(len(src))
	if size > *remaining+2 {
		return nil, errLimit
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The 7 or 9 bytes removed per frame cover the 4-byte size table.
	// Reserve room for the fixed MP4 metadata even for a single frame.
	buf := make([]byte, mediaOffset+size, mediaOffset+size+768)
	n, err := enc.Decode(buf[mediaOffset:], src)
	if err != nil {
		return nil, errFrames
	}
	if n > *remaining {
		return nil, errLimit
	}
	*remaining -= n
	return remux(ctx, buf[:mediaOffset+n])
}

// Compact the privately decoded buffer in place. Each ADTS frame must
// contain one access unit and use the same AudioSpecificConfig.
func remux(ctx context.Context, buf []byte) ([]byte, error) {
	rates := [...]uint32{96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000, 7350}
	data := buf[mediaOffset:]
	if len(data) < 7 {
		return nil, errFrames
	}
	t := track{sizes: make([]uint16, 0, len(data)/256)}
	end := mediaOffset
	for len(data) > 0 {
		if len(t.sizes)%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if len(data) < 7 || !adtsHeader(data) {
			return nil, errFrames
		}
		header := 7
		if data[1]&1 == 0 {
			header += 2
		} // Single-block CRC.
		length := int(data[3]&3)<<11 | int(data[4])<<3 | int(data[5])>>5
		if length <= header || length > len(data) {
			return nil, errFrames
		}
		index := data[2] >> 2 & 15
		channels := (data[2]&1)<<2 | data[3]>>6
		if data[2]>>6 != 1 || data[6]&3 != 0 || int(index) >= len(rates) || rates[index] > math.MaxUint16 || channels == 0 || channels > 6 {
			return nil, errFormat
		}
		if len(t.sizes) == 0 {
			t.index, t.channels, t.rate = index, channels, rates[index]
		} else if index != t.index || channels != t.channels {
			return nil, errFormat
		}
		if len(t.sizes) == maxFrames {
			return nil, errLimit
		}
		t.sizes = append(t.sizes, uint16(length-header))
		end += copy(buf[end:], data[header:length])
		data = data[length:]
	}
	return t.movie(buf[:end]), nil
}
