package codexaudio

import (
	"encoding/base64"
	"encoding/binary"
	"unsafe"
)

// Read only container metadata, including a trailing moov after a long mdat.
// A missing or indeterminate duration belongs to the upstream decoder.
type clipBytes interface {
	size() int
	at(offset, n int) []byte
}
type binaryClip []byte

func (b binaryClip) size() int { return len(b) }
func (b binaryClip) at(offset, n int) []byte {
	if offset < 0 || n < 0 || offset > len(b)-n {
		return nil
	}
	return b[offset : offset+n]
}

type encodedClip struct {
	data   string
	length int
}

func (b encodedClip) size() int { return b.length }
func (b encodedClip) at(offset, n int) []byte {
	if offset < 0 || n < 1 || n > 32 || offset > b.length-n {
		return nil
	}
	start, end := offset/3*4, min(len(b.data), (offset+n+2)/3*4)
	src := unsafe.Slice(unsafe.StringData(b.data), len(b.data))[start:end]
	encoding := base64.StdEncoding
	if len(src)%4 != 0 {
		encoding = base64.RawStdEncoding
	}
	var scratch [36]byte
	size, err := encoding.Decode(scratch[:], src)
	if err != nil || size < n+offset%3 {
		return nil
	}
	return scratch[offset%3 : offset%3+n]
}
func tooLong(b clipBytes) bool {
	first := b.at(0, 12)
	if len(first) < 12 {
		return false
	}
	switch {
	case string(first[:4]) == "RIFF" && string(first[8:]) == "WAVE":
		return longWave(b)
	case string(first[4:8]) == "ftyp":
		return longMovie(b)
	}
	return false
}
func longWave(b clipBytes) bool {
	var rate, bytes uint64
	offset := 12
	for i := 0; i < 128; i++ {
		chunk := b.at(offset, 8)
		if len(chunk) < 8 {
			return false
		}
		n := uint64(binary.LittleEndian.Uint32(chunk[4:]))
		if n > uint64(b.size()-offset-8) {
			return false
		}
		switch string(chunk[:4]) {
		case "fmt ":
			if n < 16 {
				return false
			}
			params := b.at(offset+8, 16)
			if len(params) != 16 {
				return false
			}
			tag := binary.LittleEndian.Uint16(params)
			if tag != 1 && tag != 3 && tag != 0xfffe {
				return false
			}
			rate = uint64(binary.LittleEndian.Uint32(params[8:]))
		case "data":
			bytes += n
		}
		if rate > 0 && bytes > rate*maxSeconds {
			return true
		}
		offset += 8 + int(n) + int(n&1)
	}
	return false
}
func longMovie(b clipBytes) bool {
	end, offset, inMovie := b.size(), 0, false
	for i := 0; i < 256; i++ {
		chunk := b.at(offset, 8)
		if len(chunk) < 8 || offset > end-8 {
			return false
		}
		n := uint64(binary.BigEndian.Uint32(chunk))
		skip := 8
		switch n {
		case 0:
			n = uint64(end - offset)
		case 1:
			ext := b.at(offset+8, 8)
			if len(ext) < 8 {
				return false
			}
			n = binary.BigEndian.Uint64(ext)
			skip = 16
		}
		if n < uint64(skip) || n > uint64(end-offset) {
			return false
		}
		switch string(chunk[4:]) {
		case "moov":
			if inMovie {
				return false
			}
			end, offset, inMovie = offset+int(n), offset+skip, true
			continue
		case "mvhd":
			if !inMovie {
				return false
			}
			m := b.at(offset+skip, min(32, int(n)-skip))
			if len(m) < 20 {
				return false
			}
			switch m[0] {
			case 0:
				scale, units := binary.BigEndian.Uint32(m[12:]), binary.BigEndian.Uint32(m[16:])
				return scale > 0 && units != ^uint32(0) && uint64(units) > maxSeconds*uint64(scale)
			case 1:
				if len(m) < 32 {
					return false
				}
				scale, units := binary.BigEndian.Uint32(m[20:]), binary.BigEndian.Uint64(m[24:])
				return scale > 0 && units != ^uint64(0) && units > maxSeconds*uint64(scale)
			}
			return false
		}
		offset += int(n)
	}
	return false
}
