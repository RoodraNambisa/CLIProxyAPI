package codexaudio

import "encoding/binary"

// One nonfragmented ISO BMFF audio track. Put all samples in one mdat
// chunk and write the index after it, without moving the payload again.
const fileType = "\x00\x00\x00\x1cftypM4A \x00\x00\x00\x00M4A isommp42"
const mediaOffset = len(fileType) + 8

type movieBytes []byte

func (b *movieBytes) begin(kind string) int {
	start := len(*b)
	b.words(0)
	*b = append(*b, kind...)
	return start
}

func (b movieBytes) end(start int) {
	binary.BigEndian.PutUint32(b[start:], uint32(len(b)-start))
}

func (b *movieBytes) words(values ...uint32) {
	for _, v := range values {
		*b = binary.BigEndian.AppendUint32(*b, v)
	}
}

func (b *movieBytes) identity() {
	b.words(0x10000, 0, 0, 0, 0x10000, 0, 0, 0, 0x40000000)
}

func (t track) movie(data []byte) []byte {
	b := movieBytes(data)
	copy(b, fileType)
	copy(b[len(fileType)+4:], "mdat")
	b.end(len(fileType))
	duration := uint32(len(t.sizes)) * samplesPerFrame

	movie := b.begin("moov")
	header := b.begin("mvhd")
	b.words(0, 0, 0, t.rate, duration, 0x10000, 0x01000000, 0, 0)
	b.identity()
	b.words(0, 0, 0, 0, 0, 0, 2)
	b.end(header)

	audio := b.begin("trak")
	header = b.begin("tkhd")
	b.words(7, 0, 0, 1, 0, duration, 0, 0, 0, 0x01000000)
	b.identity()
	b.words(0, 0)
	b.end(header)

	media := b.begin("mdia")
	header = b.begin("mdhd")
	b.words(0, 0, 0, t.rate, duration, 0x55c40000) // Language und.
	b.end(header)
	handler := b.begin("hdlr")
	b.words(0, 0)
	b = append(b, "soun"...)
	b.words(0, 0, 0)
	b = append(b, "SoundHandler\x00"...)
	b.end(handler)
	info := b.begin("minf")
	sound := b.begin("smhd")
	b.words(0, 0)
	b.end(sound)
	b.localData()
	t.samples(&b)
	b.end(info)
	b.end(media)
	b.end(audio)
	b.end(movie)
	return b
}

func (b *movieBytes) localData() {
	info := b.begin("dinf")
	refs := b.begin("dref")
	b.words(0, 1)
	link := b.begin("url ")
	b.words(1) // Self-contained.
	b.end(link)
	b.end(refs)
	b.end(info)
}

func (t track) samples(b *movieBytes) {
	total := uint32(len(t.sizes))
	table := b.begin("stbl")
	desc := b.begin("stsd")
	b.words(0, 1)
	entry := b.begin("mp4a")
	b.words(0, 1, 0, 0, uint32(t.channels)<<16|16, 0, t.rate<<16)
	es := b.begin("esds")
	b.words(0)
	// MPEG-4 ES_Descriptor, DecoderConfigDescriptor (MPEG-4 audio),
	// DecoderSpecificInfo (AAC-LC, frequency index, channels), SLConfig.
	*b = append(*b, 0x03, 25, 0, 1, 0, 0x04, 17, 0x40, 0x15, 0, 0, 0)
	b.words(0, 0)
	*b = append(*b, 0x05, 2, 2<<3|t.index>>1, t.index<<7|t.channels<<3, 0x06, 1, 2)
	b.end(es)
	b.end(entry)
	b.end(desc)
	timing := b.begin("stts")
	b.words(0, 1, total, samplesPerFrame)
	b.end(timing)
	chunks := b.begin("stsc")
	b.words(0, 1, 1, total, 1)
	b.end(chunks)
	sizes := b.begin("stsz")
	b.words(0, 0, total)
	for _, size := range t.sizes {
		b.words(uint32(size))
	}
	b.end(sizes)
	offsets := b.begin("stco")
	b.words(0, 1, uint32(mediaOffset))
	b.end(offsets)
	b.end(table)
}
