package live

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func liveAudioPeer(t *testing.T, direction string) (*webrtc.PeerConnection, *webrtc.TrackLocalStaticRTP) {
	t.Helper()
	peer := localMediaPeer(t, localMediaAPI(t))
	init := webrtc.RTPTransceiverInit{Direction: webrtc.NewRTPTransceiverDirection(direction)}
	if direction == "recvonly" {
		if _, err := peer.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio, init); err != nil {
			t.Fatal(err)
		}
		return peer, nil
	}
	track, err := webrtc.NewTrackLocalStaticRTP(mediaOpusCodec, "audio", "fixture")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.AddTransceiverFromTrack(track, init); err != nil {
		t.Fatal(err)
	}
	return peer, track
}

// Keep the real ICE and DTLS descriptions. Only change how the audio
// direction is expressed by a peer that supports session-level attributes.
func liveAudioFixtureSDP(raw, direction, scope string) string {
	audio, rest, more := strings.Cut(raw, "m=application ")
	for _, value := range []string{"sendrecv", "sendonly", "recvonly"} {
		audio = strings.Replace(audio, "a="+value+"\r\n", "", 1)
	}
	switch scope {
	case "session":
		audio = strings.Replace(audio, "m=audio", "a="+direction+"\r\nm=audio", 1)
	case "media":
		audio += "a=" + direction + "\r\n"
	}
	if more {
		audio += "m=application " + rest
	}
	return audio
}

func TestPublicLiveAudioNegotiation(t *testing.T) {
	for _, tc := range []struct {
		name, offer, answer, scope string
	}{
		{"uplink", "sendonly", "recvonly", "media"},
		{"downlink", "recvonly", "sendonly", "media"},
		{"narrow-uplink", "sendrecv", "recvonly", "media"},
		{"narrow-downlink", "sendrecv", "sendonly", "media"},
		{"inherited-uplink", "sendonly", "recvonly", "session"},
		{"inherited-downlink", "recvonly", "sendonly", "session"},
		{"inherited-narrow-uplink", "sendrecv", "recvonly", "session"},
		{"inherited-narrow-downlink", "sendrecv", "sendonly", "session"},
		{"default", "sendrecv", "sendrecv", "default"},
		{"both-send", "sendonly", "sendonly", "media"},
		{"both-receive", "recvonly", "recvonly", "media"},
	} {
		for _, relay := range []bool{false, true} {
			mode := map[bool]string{false: "direct", true: "relay"}[relay]
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				client, mic := liveAudioPeer(t, tc.offer)
				toClient := observeMediaAudio(client)
				raw := localMediaDescription(t, client, true)
				offer := liveAudioFixtureSDP(raw, tc.offer, tc.scope)
				upstream, speaker := liveAudioPeer(t, tc.answer)
				toServer := observeMediaAudio(upstream)
				answers := make(chan string, 1)
				h, _, _ := publicLiveFixture(t, relay, func(w http.ResponseWriter, r *http.Request) {
					body, _ := readLiveEnvelope(r.Body)
					payload, _ := parseLiveSession(body)
					if !relay && payload.offer != offer {
						t.Error("direct mode rewrote the client offer")
					}
					if relay && !strings.Contains(payload.offer, "a="+tc.offer+"\r\n") {
						t.Errorf("relay did not offer %s audio", tc.offer)
					}
					if strings.Contains(payload.offer, "m=application") {
						t.Error("created an unrequested event channel")
					}
					remote := payload.offer
					if !relay {
						remote = raw
					}
					answer := publicLiveAnswer(t, r.Context(), upstream, remote)
					answer = liveAudioFixtureSDP(answer, tc.answer, tc.scope)
					answers <- answer
					reply, _ := marshalLiveSession(map[string]string{"id": "audio"}, answer)
					w.WriteHeader(http.StatusCreated)
					_, _ = w.Write(reply)
				})
				if !relay {
					h.liveSessions.capacity = 0
				}
				c, rec := publicLiveRequest(t.Context(), publicLiveBody(t, offer))
				h.HandleLiveSession(c)
				if tc.offer == tc.answer && tc.offer != "sendrecv" {
					if rec.Code != http.StatusBadGateway {
						t.Fatalf("incompatible directions returned %d", rec.Code)
					}
					assertPublicLiveReleased(t, h)
					return
				}
				_, answer, ok := liveSessionAnswer(rec.Body.Bytes())
				if rec.Code != http.StatusCreated || !ok {
					t.Fatalf("audio session failed, status=%d", rec.Code)
				}
				if !relay {
					if answer != receiveMediaValue(t, answers) {
						t.Fatal("direct mode rewrote the upstream answer")
					}
					assertPublicLiveReleased(t, h)
					answer = liveAudioFixtureSDP(answer, tc.answer, "media")
				}
				original, ok := parseLiveSDP(offer, nil)
				desc, valid := parseLiveSDP(answer, original)
				if !ok || !valid || len(desc.MediaDescriptions) != 1 || liveAudioDirection(desc, desc.MediaDescriptions[0]) != tc.answer {
					t.Fatalf("downstream did not negotiate %s audio", tc.answer)
				}
				if err := client.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer}); err != nil {
					t.Fatal(err)
				}
				if tc.answer != "sendonly" {
					sendMediaAudio(t, mic, toServer, []byte{0xf8, 0xff, 0xfe})
				}
				if tc.answer != "recvonly" {
					sendMediaAudio(t, speaker, toClient, []byte{0xf8, 0xfe, 0xfd})
				}
				h.Close()
				assertPublicLiveReleased(t, h)
			})
		}
	}
}

func TestPublicLiveNoEventsAndLegacyVoice(t *testing.T) {
	client, _ := liveAudioPeer(t, "sendrecv")
	offer := localMediaDescription(t, client, true)
	factory := localMediaFactory(t, 1)
	session, outbound, err := factory.NewLiveSession(t.Context(), t.Context(), offer, "direct", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = session.Close() }()
	if session.upToDown != nil || session.downToUp != nil || strings.Contains(outbound, "m=application") {
		t.Error("audio-only relay allocated event queues without a downstream data channel")
	}
	remote, _ := liveAudioPeer(t, "sendrecv")
	answer := publicLiveAnswer(t, t.Context(), remote, outbound)
	answer = liveAudioFixtureSDP(answer, "sendrecv", "default")
	if _, err := session.AcceptUpstreamAnswer(t.Context(), answer); err != nil {
		t.Fatal(err)
	}
	var applied sdp.SessionDescription
	if err := applied.UnmarshalString(session.upstream.RemoteDescription().SDP); err != nil {
		t.Fatal(err)
	}
	if _, explicit := applied.MediaDescriptions[0].Attribute(sdp.AttrKeySendRecv); !explicit {
		t.Error("Pion did not receive an explicit audio direction")
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	legacy, outbound, err := factory.NewSession(t.Context(), t.Context(), offer, "direct")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = legacy.Close() }()
	if legacy.upToDown == nil || legacy.downToUp == nil || !strings.Contains(outbound, "m=application") {
		t.Fatal("legacy voice event channel changed")
	}
}

func TestPublicLiveDownlinkAudioKeepsVideoUplinkAndEvents(t *testing.T) {
	client := localMediaPeer(t, localVideoAPI(t, "1"))
	localMediaTrack(t, client)
	video, _ := localVideoTrack(t, client, "1")
	audio := observeMediaAudio(client)
	events, err := client.CreateDataChannel(realtimeDataChannelLabel, nil)
	if err != nil {
		t.Fatal(err)
	}
	opened := make(chan struct{})
	events.OnOpen(func() { close(opened) })
	messages := make(chan string, 1)
	events.OnMessage(func(msg webrtc.DataChannelMessage) { messages <- string(msg.Data) })
	upstream := localMediaPeer(t, localVideoAPI(t, "1"))
	speaker := localMediaTrack(t, upstream)
	_, frames := observeMediaAV(t, upstream)
	ready := make(chan *webrtc.DataChannel, 1)
	upstream.OnDataChannel(func(channel *webrtc.DataChannel) {
		channel.OnOpen(func() { ready <- channel })
	})
	h, _, _ := publicLiveFixture(t, true, func(w http.ResponseWriter, r *http.Request) {
		body, _ := readLiveEnvelope(r.Body)
		payload, _ := parseLiveSession(body)
		answer := publicLiveAnswer(t, r.Context(), upstream, payload.offer)
		// The first m-line is audio. Keep the video and SCTP sections intact.
		answer = strings.Replace(answer, "a=sendrecv\r\n", "a=sendonly\r\n", 1)
		reply, _ := marshalLiveSession(map[string]string{"id": "downlink"}, answer)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(reply)
	})
	offer := localMediaDescription(t, client, true)
	c, rec := publicLiveRequest(t.Context(), publicLiveBody(t, offer))
	h.HandleLiveSession(c)
	_, answer, ok := liveSessionAnswer(rec.Body.Bytes())
	if rec.Code != http.StatusCreated || !ok {
		t.Fatalf("mixed session failed, status=%d", rec.Code)
	}
	var desc sdp.SessionDescription
	if err := desc.UnmarshalString(answer); err != nil || len(desc.MediaDescriptions) != 3 ||
		liveAudioDirection(&desc, desc.MediaDescriptions[0]) != "sendonly" ||
		!strings.Contains(answer, "b=TIAS:1800000") {
		t.Fatal("answer changed the audio direction or lost the video budget")
	}
	if err := client.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer}); err != nil {
		t.Fatal(err)
	}
	receiveMediaValue(t, opened)
	remote := receiveMediaValue(t, ready)
	sendMediaAudio(t, speaker, audio, []byte{0xf8, 0xff, 0xfe})
	checkVideoFrame(t, video, frames, "1")
	for range mediaDataQueueSize + 1 {
		if err := remote.SendText("event"); err != nil || receiveMediaValue(t, messages) != "event" {
			t.Fatal("data channel stalled after direction negotiation")
		}
	}
	if err := events.Close(); err != nil {
		t.Fatal(err)
	}
	assertPublicLiveReleased(t, h)
}

func TestPublicLivePendingRegistryCapacity(t *testing.T) {
	started := make(chan struct{})
	var hits atomic.Int32
	h, cfg, _ := publicLiveFixture(t, true, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if hits.Add(1) == 1 {
			close(started)
			<-r.Context().Done()
			return
		}
		w.WriteHeader(http.StatusUnprocessableEntity)
	}, func(cfg *config.Config) { cfg.Codex.LiveMediaRelay.MaxSessions = 8 })
	h.liveSessions.capacity = 1
	body := publicLiveBody(t, mediaClientOffer(t))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first, response := publicLiveRequest(ctx, body)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.HandleLiveSession(first)
	}()
	receiveMediaValue(t, started)
	// A fresh media factory must still account for the old pending offer.
	h.UpdateConfig(cfg)
	useLocalHandlerMedia(t, h)
	var group sync.WaitGroup
	for range 5 {
		c, rec := publicLiveRequest(t.Context(), body)
		group.Go(func() {
			h.HandleLiveSession(c)
			if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "live_media_capacity") {
				t.Errorf("concurrent reservation returned %d", rec.Code)
			}
		})
	}
	group.Wait()
	if hits.Load() != 1 {
		t.Errorf("full registry still sent %d offers", hits.Load())
	}
	cancel()
	receiveMediaValue(t, done)
	if response.Code != 499 {
		t.Fatalf("cancelled setup returned %d", response.Code)
	}
	assertPublicLiveReleased(t, h)
	for range 2 {
		c, rec := publicLiveRequest(t.Context(), body)
		h.HandleLiveSession(c)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Fatalf("failed setup retained a reservation, status=%d", rec.Code)
		}
		assertPublicLiveReleased(t, h)
	}
}

func TestPublicLiveRegistryPublishRace(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		store := newCallStore()
		store.capacity = 1
		t.Cleanup(store.close)
		call, _ := newCallFixture(t, "live_publish", callOwner{1})
		reservation := store.reserve()
		if reservation == nil || store.reserve() != nil {
			t.Fatal("pending setup did not reserve the last slot")
		}
		start := make(chan struct{})
		var workers sync.WaitGroup
		var published atomic.Int32
		for range 4 {
			workers.Go(func() {
				<-start
				if reservation.publish(call) == nil {
					published.Add(1)
				}
			})
			workers.Go(func() { <-start; reservation.release() })
		}
		if shutdown {
			workers.Go(func() { <-start; store.close() })
		}
		close(start)
		workers.Wait()
		if published.Load() > 1 || store.reserved != 0 {
			t.Fatal("publication and cancellation spent the same reservation twice")
		}
		if shutdown {
			if store.reserve() != nil || store.find(call.id, call.owner) != nil {
				t.Fatal("shutdown kept a public session or admitted new work")
			}
			continue
		}
		if published.Load() == 1 {
			if store.reserve() != nil || store.find(call.id, call.owner) != call {
				t.Fatal("published call lost its slot")
			}
			store.remove(call)
		}
		next := store.reserve()
		if next == nil || store.reserve() != nil {
			t.Fatal("reservation was not reusable exactly once")
		}
		next.release()
	}
}

func TestPublicLiveAudioAnswerConcurrentClose(t *testing.T) {
	factory := localMediaFactory(t, 1)
	for _, direction := range []string{"recvonly", "sendonly", "sendrecv"} {
		t.Run(direction, func(t *testing.T) {
			client, _ := liveAudioPeer(t, direction)
			setup, cancel := context.WithCancel(t.Context())
			defer cancel()
			session, offer, err := factory.NewLiveSession(setup, t.Context(), localMediaDescription(t, client, true), "direct", 0)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = session.Close() }()
			remote, _ := liveAudioPeer(t, webrtc.NewRTPTransceiverDirection(direction).Revers().String())
			answer := publicLiveAnswer(t, t.Context(), remote, offer)
			start := make(chan struct{})
			var workers sync.WaitGroup
			workers.Go(func() { <-start; _, _ = session.AcceptUpstreamAnswer(setup, answer) })
			workers.Go(func() { <-start; cancel() })
			workers.Go(func() { <-start; _ = session.Close() })
			close(start)
			workers.Wait()
			receiveMediaValue(t, session.finished)
			if factory.limiter.active != 0 || session.Commit(func() error { return nil }) == nil {
				t.Fatal("closed audio session remained active")
			}
		})
	}
}
