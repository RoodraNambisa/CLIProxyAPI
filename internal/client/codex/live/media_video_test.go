package live

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
)

func localVideoCodec(mode string) webrtc.RTPCodecParameters {
	return webrtc.RTPCodecParameters{
		PayloadType: 120,
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType: webrtc.MimeTypeH264, ClockRate: 90000,
			SDPFmtpLine:  "level-asymmetry-allowed=1;profile-level-id=42e01f;packetization-mode=" + mode,
			RTCPFeedback: []webrtc.RTCPFeedback{{Type: "ccm", Parameter: "fir"}},
		},
	}
}

func localVideoAPI(t testing.TB, mode string, alternatives ...webrtc.RTPCodecParameters) *webrtc.API {
	t.Helper()
	api := localMediaAPI(t)
	codecs, err := mediaCodecs(append(alternatives, localVideoCodec(mode))...)
	if err != nil {
		t.Fatal(err)
	}
	codecs(api)
	return api
}

func localVideoTrack(t testing.TB, peer *webrtc.PeerConnection, mode string) (*webrtc.TrackLocalStaticRTP, *webrtc.RTPSender) {
	t.Helper()
	track, err := webrtc.NewTrackLocalStaticRTP(localVideoCodec(mode).RTPCodecCapability, "camera", "fixture")
	if err != nil {
		t.Fatal(err)
	}
	tr, err := peer.AddTransceiverFromTrack(track, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionSendonly})
	if err != nil {
		t.Fatal(err)
	}
	return track, tr.Sender()
}

func observeMediaAV(t testing.TB, peer *webrtc.PeerConnection) (<-chan []byte, <-chan *rtp.Packet) {
	audio, video := make(chan []byte, 1), make(chan *rtp.Packet, 8)
	done := t.Context().Done()
	peer.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		for {
			packet, _, err := track.ReadRTP()
			if err != nil {
				return
			}
			if track.Kind() == webrtc.RTPCodecTypeAudio {
				select {
				case audio <- packet.Payload:
				case <-done:
					return
				}
				continue
			}
			select {
			case video <- packet:
			case <-done:
				return
			}
		}
	})
	return audio, video
}

type mediaVideoFixture struct {
	session                                 *pionMediaSession
	cancel                                  context.CancelCauseFunc
	upstream                                *webrtc.PeerConnection
	clientVideo, clientAudio, upstreamAudio *webrtc.TrackLocalStaticRTP
	sender                                  *webrtc.RTPSender
	video                                   <-chan *rtp.Packet
	toClient, toUpstream                    <-chan []byte
	clientData, upstreamData                *webrtc.DataChannel
}

func newMediaVideoFixture(t testing.TB, factory *pionMediaRelay, mode string, limit int) *mediaVideoFixture {
	t.Helper()
	f := &mediaVideoFixture{}
	alternatives := []webrtc.RTPCodecParameters{{
		PayloadType: 96, RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
	}}
	if mode == "1" {
		singleNAL := localVideoCodec("0")
		singleNAL.PayloadType = 104
		alternatives = append(alternatives, singleNAL)
	}
	client := localMediaPeer(t, localVideoAPI(t, mode, alternatives...))
	f.clientAudio = localMediaTrack(t, client)
	f.toClient, _ = observeMediaAV(t, client)
	f.clientVideo, f.sender = localVideoTrack(t, client, mode)
	clientData, err := client.CreateDataChannel(realtimeDataChannelLabel, nil)
	if err != nil {
		t.Fatal(err)
	}
	f.clientData = clientData
	opened := make(chan struct{})
	clientData.OnOpen(func() { close(opened) })
	setup, cancelSetup := context.WithCancel(t.Context())
	defer cancelSetup()
	lifetime, cancel := context.WithCancelCause(t.Context())
	f.cancel = cancel
	t.Cleanup(func() { cancel(context.Canceled) })
	session, offer, err := factory.NewLiveSession(setup, lifetime, localMediaDescription(t, client, true), "direct", limit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := session.Close(); err != nil {
			t.Error(err)
		}
	})
	f.session = session
	if !strings.Contains(offer, "a=rtpmap:102 H264/90000") || !strings.Contains(offer, "a=sendonly") ||
		!strings.Contains(offer, "packetization-mode="+mode) || !strings.Contains(offer, "opus/48000/2") {
		t.Fatal("missing upstream H.264 sendonly or Opus")
	}
	f.upstream = localMediaPeer(t, localVideoAPI(t, mode))
	f.upstreamAudio = localMediaTrack(t, f.upstream)
	f.toUpstream, f.video = observeMediaAV(t, f.upstream)
	ready := make(chan *webrtc.DataChannel, 1)
	f.upstream.OnDataChannel(func(dc *webrtc.DataChannel) {
		dc.OnOpen(func() { ready <- dc })
	})
	if err := f.upstream.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: offer}); err != nil {
		t.Fatal(err)
	}
	answer, err := session.AcceptUpstreamAnswer(setup, localMediaDescription(t, f.upstream, false))
	if err != nil {
		t.Fatalf("video answer: %v (%v)", err, errors.Unwrap(err))
	}
	if limit == 0 {
		limit = 4000
	}
	if strings.Contains(answer, "VP8") || strings.Contains(answer, "a=rtpmap:104") ||
		!strings.Contains(answer, "a=rtpmap:120 H264/90000") || !strings.Contains(answer, "a=recvonly") ||
		!strings.Contains(answer, fmt.Sprintf("b=AS:%d\r\nb=TIAS:%d\r\n", limit, limit*1000)) {
		t.Fatal("downstream video format, direction or bandwidth changed")
	}
	if err := session.Commit(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	cancelSetup()
	if err := client.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer}); err != nil {
		t.Fatal(err)
	}
	receiveMediaValue(t, opened)
	f.upstreamData = receiveMediaValue(t, ready)
	return f
}

func checkVideoFrame(t *testing.T, source *webrtc.TrackLocalStaticRTP, target <-chan *rtp.Packet, mode string) uint32 {
	t.Helper()
	// A synthetic 16x16 constrained baseline IDR with one black I_PCM macroblock.
	frame := []byte{
		0, 0, 0, 1, 0x67, 0x42, 0xe0, 0x1f, 0xda, 0x79,
		0, 0, 0, 1, 0x68, 0xce, 0x38, 0x80,
		0, 0, 0, 1, 0x65, 0xb8, 0x48, 0x68,
	}
	frame = append(frame, bytes.Repeat([]byte{16}, 256)...)
	frame = append(frame, bytes.Repeat([]byte{128}, 128)...)
	frame = append(frame, 0x80)
	payloader := codecs.H264Payloader{DisableStapA: mode == "0"}
	mtu := uint16(1200)
	if mode == "1" {
		mtu = 120 // Force STAP-A and multiple FU-A packets.
	}
	payloads := payloader.Payload(mtu, frame)
	var depacketizer codecs.H264Packet
	var decoded []byte
	var ssrc uint32
	for i, payload := range payloads {
		packet := &rtp.Packet{Header: rtp.Header{Version: 2, SequenceNumber: uint16(65534 + i), Timestamp: 90000, Marker: i == len(payloads)-1}, Payload: payload}
		if err := packet.SetExtension(12, []byte{0x12, 0x34}); err != nil {
			t.Fatal(err)
		}
		if err := source.WriteRTP(packet); err != nil {
			t.Fatal(err)
		}
		got := receiveMediaValue(t, target)
		if got.SequenceNumber != packet.SequenceNumber || got.Timestamp != packet.Timestamp || got.Marker != packet.Marker ||
			got.Extension || got.PayloadType != 102 || !bytes.Equal(got.Payload, payload) || (i > 0 && ssrc != got.SSRC) {
			t.Fatalf("video packet %d was damaged or negotiated with the wrong PT", i)
		}
		nalus, err := depacketizer.Unmarshal(got.Payload)
		if err != nil {
			t.Fatal(err)
		}
		decoded = append(decoded, nalus...)
		ssrc = got.SSRC
	}
	if !bytes.Equal(decoded, frame) {
		t.Fatal("H.264 frame changed after reassembly")
	}
	return ssrc
}

func TestMediaVideoOpusEventsAndFeedback(t *testing.T) {
	for _, mode := range []string{"1", "0"} {
		t.Run("mode-"+mode, func(t *testing.T) {
			f := newMediaVideoFixture(t, localMediaFactory(t, 1), mode, 0)
			ssrc := checkVideoFrame(t, f.clientVideo, f.video, mode)
			clientSSRC := uint32(f.sender.GetParameters().Encodings[0].SSRC)
			feedback := make(chan rtcp.Packet, 2)
			go func() {
				for {
					packets, _, err := f.sender.ReadRTCP()
					if err != nil {
						return
					}
					for _, packet := range packets {
						switch packet.(type) {
						case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
							feedback <- packet
						}
					}
				}
			}()
			if err := f.upstream.WriteRTCP([]rtcp.Packet{
				&rtcp.PictureLossIndication{MediaSSRC: ssrc},
				&rtcp.FullIntraRequest{FIR: []rtcp.FIREntry{{SSRC: ssrc, SequenceNumber: 9}}},
			}); err != nil {
				t.Fatal(err)
			}
			if pli, ok := receiveMediaValue(t, feedback).(*rtcp.PictureLossIndication); !ok || pli.MediaSSRC != clientSSRC {
				t.Fatal("PLI did not reach the original camera SSRC")
			}
			if fir, ok := receiveMediaValue(t, feedback).(*rtcp.FullIntraRequest); !ok || len(fir.FIR) != 1 || fir.FIR[0].SSRC != clientSSRC || fir.FIR[0].SequenceNumber != 9 {
				t.Fatal("FIR did not reach the original camera SSRC")
			}
			for _, pair := range [][2]*webrtc.DataChannel{{f.clientData, f.upstreamData}, {f.upstreamData, f.clientData}} {
				messages := make(chan webrtc.DataChannelMessage, 1)
				pair[1].OnMessage(func(msg webrtc.DataChannelMessage) { messages <- msg })
				if err := pair[0].SendText("video-event"); err != nil {
					t.Fatal(err)
				}
				if msg := receiveMediaValue(t, messages); !msg.IsString || string(msg.Data) != "video-event" {
					t.Fatal("event failed during video")
				}
			}
			sendMediaAudio(t, f.clientAudio, f.toUpstream, []byte{0xf8, 0xff, 0xfe})
			sendMediaAudio(t, f.upstreamAudio, f.toClient, []byte{0xf8, 0xfe, 0xfd})
			cause := errors.New("end local video session")
			f.cancel(cause)
			receiveMediaValue(t, f.session.finished)
			if !errors.Is(context.Cause(f.session.ctx), cause) {
				t.Fatal("live cancellation lost its cause")
			}
		})
	}
}

func TestMediaVideoAndBidirectionalOpusUnderLoad(t *testing.T) {
	f := newMediaVideoFixture(t, localMediaFactory(t, 1), "1", 0)
	video := &rtp.Packet{Header: rtp.Header{Version: 2, Marker: true}, Payload: bytes.Repeat([]byte{0x65}, 1200)}
	clientAudio := &rtp.Packet{Header: rtp.Header{Version: 2}, Payload: []byte{0xf8, 0xff, 0xfe}}
	serverAudio := &rtp.Packet{Header: rtp.Header{Version: 2}, Payload: []byte{0xf8, 0xfe, 0xfd}}
	// Interleave eight RTP video packets per 20 ms Opus sample. A one-second
	// burst stays within 4 Mbps including the RTP headers.
	for i := range 50 {
		clientAudio.SequenceNumber, clientAudio.Timestamp = uint16(i), uint32(i*960)
		serverAudio.Header = clientAudio.Header
		for j := range 8 {
			video.SequenceNumber, video.Timestamp = uint16(i*8+j), uint32(i*1800)
			video.Marker = j == 7
			if err := f.clientVideo.WriteRTP(video); err != nil {
				t.Fatal(err)
			}
			if j == 3 {
				if err := f.clientAudio.WriteRTP(clientAudio); err != nil {
					t.Fatal(err)
				}
				if err := f.upstreamAudio.WriteRTP(serverAudio); err != nil {
					t.Fatal(err)
				}
			}
		}
		for j := range 8 {
			got := receiveMediaValue(t, f.video)
			if got.SequenceNumber != uint16(i*8+j) || !bytes.Equal(got.Payload, video.Payload) {
				t.Fatal("lost video during concurrent audio")
			}
		}
		if !bytes.Equal(receiveMediaValue(t, f.toUpstream), clientAudio.Payload) ||
			!bytes.Equal(receiveMediaValue(t, f.toClient), serverAudio.Payload) {
			t.Fatal("lost audio during concurrent video")
		}
	}
}

func TestMediaVideoBandwidthAndSlotRecovery(t *testing.T) {
	factory := localMediaFactory(t, 2)
	limited := newMediaVideoFixture(t, factory, "1", 1)
	other := newMediaVideoFixture(t, factory, "1", 0)
	if _, _, err := factory.NewSession(t.Context(), t.Context(), "unused", "direct"); !errors.Is(err, errMediaCapacity) {
		t.Fatal("video sessions bypassed shared capacity")
	}
	failures := make(chan error, 1)
	limited.session.SetCloseHandler(func(err error) { failures <- err })
	payload := append([]byte{0x65}, make([]byte, 1100)...)
	if err := limited.clientVideo.WriteRTP(&rtp.Packet{Header: rtp.Header{Version: 2, SequenceNumber: 1, Marker: true}, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	if err := receiveMediaValue(t, failures); !errors.Is(err, errMediaVideoBandwidth) {
		t.Fatalf("wrong bandwidth failure: %v", err)
	}
	release, ok := factory.limiter.acquire(2)
	if !ok {
		t.Fatal("video bandwidth rejection retained a slot")
	}
	release()
	checkVideoFrame(t, other.clientVideo, other.video, "1")
	sendMediaAudio(t, other.clientAudio, other.toUpstream, []byte{0xf8, 0xff, 0xfe})
}

func TestMediaVideoBudget(t *testing.T) {
	budget := newMediaVideoBudget(4000)
	now := time.Now()
	if !budget.take(now, 500000) || budget.take(now, 1) || !budget.take(now.Add(time.Millisecond), 500) ||
		budget.take(now.Add(time.Millisecond), 1) || budget.take(now.Add(time.Hour), 500001) {
		t.Fatal("video budget does not enforce a one-second token bucket")
	}
}

func BenchmarkMediaVideoLoopback(b *testing.B) {
	f := newMediaVideoFixture(b, localMediaFactory(b, 1), "1", 1000000)
	packet := &rtp.Packet{Header: rtp.Header{Version: 2, Marker: true}, Payload: make([]byte, 1200)}
	packet.Payload[0] = 0x65
	b.SetBytes(int64(len(packet.Payload)))
	b.ReportAllocs()
	for b.Loop() {
		packet.SequenceNumber++
		packet.Timestamp += 3000
		if err := f.clientVideo.WriteRTP(packet); err != nil {
			b.Fatal(err)
		}
		if got := receiveMediaValue(b, f.video); got.SequenceNumber != packet.SequenceNumber || !bytes.Equal(got.Payload, packet.Payload) {
			b.Fatal("video loopback mismatch")
		}
	}
}
