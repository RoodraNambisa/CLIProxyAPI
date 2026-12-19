package live

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/pion/webrtc/v4"
)

func localVideoOffer(t *testing.T) string {
	t.Helper()
	peer := localMediaPeer(t, localVideoAPI(t, "1"))
	localMediaTrack(t, peer)
	localVideoTrack(t, peer, "1")
	if _, err := peer.CreateDataChannel(realtimeDataChannelLabel, nil); err != nil {
		t.Fatal(err)
	}
	return localMediaDescription(t, peer, true)
}

func TestMediaVideoOptInAndSetupCancellation(t *testing.T) {
	offer := localVideoOffer(t)
	factory := localMediaFactory(t, 2)
	setup, cancel := context.WithCancelCause(t.Context())
	defer cancel(context.Canceled)
	video, upstream, err := factory.NewLiveSession(setup, t.Context(), offer, "direct", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = video.Close() }()
	if !strings.Contains(upstream, "m=video") {
		t.Fatal("video disappeared from the live offer")
	}
	legacy, audioOnly, err := factory.NewSession(t.Context(), t.Context(), offer, "direct")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = legacy.Close() }()
	if legacy.video != nil || strings.Contains(audioOnly, "m=video") {
		t.Fatal("the original entry point acquired video capabilities")
	}
	cause := errors.New("cancel before upstream answer")
	cancel(cause)
	receiveMediaValue(t, video.finished)
	if !errors.Is(context.Cause(video.ctx), cause) {
		t.Fatal("lost setup cancellation")
	}
	client := localMediaPeer(t, localMediaAPI(t))
	localMediaTrack(t, client)
	audio, offer, err := factory.NewLiveSession(t.Context(), t.Context(), localMediaDescription(t, client, true), "direct", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = audio.Close() }()
	if audio.video != nil || strings.Contains(offer, "m=video") || !strings.Contains(offer, "opus/48000/2") {
		t.Fatal("live audio-only offer changed")
	}
}

func TestMediaVideoConcurrentAdmission(t *testing.T) {
	offer := localVideoOffer(t)
	factory := localMediaFactory(t, 2)
	type result struct {
		session *pionMediaSession
		err     error
	}
	results := make(chan result, 12)
	for range cap(results) {
		go func() {
			session, _, err := factory.NewLiveSession(t.Context(), t.Context(), offer, "direct", 0)
			results <- result{session, err}
		}()
	}
	var sessions []*pionMediaSession
	for range cap(results) {
		got := receiveMediaValue(t, results)
		if got.err == nil {
			sessions = append(sessions, got.session)
		} else if !errors.Is(got.err, errMediaCapacity) {
			t.Error(got.err)
		}
	}
	if len(sessions) != 2 {
		t.Errorf("admitted %d video sessions, want 2", len(sessions))
	}
	var workers sync.WaitGroup
	for _, session := range sessions {
		for range 3 {
			workers.Go(func() {
				if err := session.Close(); err != nil {
					t.Error(err)
				}
			})
		}
	}
	workers.Wait()
	if factory.limiter.active != 0 {
		t.Fatal("concurrent teardown retained media capacity")
	}
}

func TestMediaVideoRejectsUnsupportedOffers(t *testing.T) {
	offer := localVideoOffer(t)
	factory := localMediaFactory(t, 1)
	for _, tc := range []struct{ name, from, to string }{
		{"wrong-codec", "H264/90000", "VP8/90000"},
		{"wrong-clock", "H264/90000", "H264/48000"},
		{"interleaved", "packetization-mode=1", "packetization-mode=2"},
		{"ambiguous-mode", "packetization-mode=1", "packetization-mode=1;packetization-mode=0"},
		{"bad-profile", "42e01f", "nothex"},
		{"inactive", "a=sendonly", "a=inactive"},
		{"receiving", "a=sendonly", "a=recvonly"},
		{"ambiguous-direction", "a=sendonly", "a=sendonly\r\na=recvonly"},
		{"shared-pt", "SAVPF 111", "SAVPF 111 120"},
		{"ssrc-simulcast", "a=sendonly", "a=sendonly\r\na=ssrc-group:SIM 111 222"},
		{"simulcast", "a=sendonly", "a=sendonly\r\na=simulcast:send a;b"},
		{"multiple-tracks", "m=video", "m=video 9 UDP/TLS/RTP/SAVPF 120\r\nm=video"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := strings.Replace(offer, tc.from, tc.to, 1)
			s, _, err := factory.NewLiveSession(t.Context(), t.Context(), bad, "direct", 0)
			if s != nil {
				_ = s.Close()
			}
			if !errors.Is(err, errMediaInvalidOffer) {
				t.Fatalf("expected invalid offer, got %v", err)
			}
		})
	}
	if s, _, err := factory.NewLiveSession(t.Context(), t.Context(), offer, "direct", -1); err == nil {
		_ = s.Close()
		t.Fatal("negative video limit enabled an unlimited session")
	}
}

func TestMediaVideoChoosesOnlyOfferedH264(t *testing.T) {
	offer := localVideoOffer(t)
	offer = strings.Replace(offer, "SAVPF 120", "SAVPF 96 104 120", 1)
	offer = strings.Replace(offer, "a=rtpmap:120", "a=rtpmap:96 VP8/90000\r\na=rtpmap:104 H264/90000\r\na=fmtp:104 profile-level-id=42e01f\r\na=rtpmap:120", 1)
	v, err := mediaVideoOffer(offer, 4000)
	if err != nil || v == nil || v.clientPT != 120 {
		t.Fatal("mode 1 not selected from mixed codecs")
	}
	v, err = mediaVideoOffer(strings.Replace(offer, "SAVPF 96 104 120", "SAVPF 96 104", 1), 4000)
	if err != nil || v == nil || v.clientPT != 104 || !strings.Contains(v.codec.SDPFmtpLine, "packetization-mode=0") {
		t.Fatal("unlisted rtpmap selected instead of default packetization mode")
	}
}

func TestMediaVideoRejectsUpstreamDowngrade(t *testing.T) {
	clientOffer := localVideoOffer(t)
	factory := localMediaFactory(t, 1)
	for _, tc := range []struct{ name, from, to string }{
		{"opus-only-peer", "", ""},
		{"inactive", "a=recvonly", "a=inactive"},
		{"sending", "a=recvonly", "a=sendrecv"},
		{"different-codec", "H264/90000", "VP8/90000"},
		{"different-mode", "packetization-mode=1", "packetization-mode=0"},
		{"different-profile", "42e01f", "64001f"},
		{"different-payload", "SAVPF 102", "SAVPF 120"},
		{"missing-video", "m=video", "m=audio"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			session, offer, err := factory.NewLiveSession(t.Context(), t.Context(), clientOffer, "direct", 0)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = session.Close() }()
			api := localMediaAPI(t)
			if tc.from != "" {
				api = localVideoAPI(t, "1")
			}
			remote := localMediaPeer(t, api)
			localMediaTrack(t, remote)
			if err := remote.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: offer}); err != nil {
				t.Fatal(err)
			}
			answer := localMediaDescription(t, remote, false)
			if tc.from != "" {
				start := strings.Index(answer, "m=video")
				if start < 0 || !strings.Contains(answer[start:], tc.from) {
					t.Fatal("missing video fixture attribute")
				}
				answer = answer[:start] + strings.Replace(answer[start:], tc.from, tc.to, 1)
			}
			if result, err := session.AcceptUpstreamAnswer(t.Context(), answer); err == nil || result != "" || !strings.Contains(err.Error(), "H.264") {
				t.Fatalf("video rejection not reported: %v", err)
			}
			select {
			case <-session.finished:
			default:
				t.Fatal("rejected video retained its session")
			}
		})
	}
}
