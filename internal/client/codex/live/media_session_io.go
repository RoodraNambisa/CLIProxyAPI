package live

import (
	"errors"
	"strings"

	"github.com/pion/webrtc/v4"
)

func (s *pionMediaSession) installMediaCallbacks() {
	for _, peer := range []*webrtc.PeerConnection{s.downstream, s.upstream} {
		peer.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
			if state == webrtc.PeerConnectionStateConnected && peer == s.upstream && s.video != nil {
				s.video.connected.Do(func() { close(s.video.ready) })
			}
			if state == webrtc.PeerConnectionStateFailed || state == webrtc.PeerConnectionStateClosed {
				go s.fail(errors.New("realtime media peer closed or failed"))
			}
		})
	}
	if s.downToUp == nil {
		return
	}
	s.downstream.OnDataChannel(func(channel *webrtc.DataChannel) {
		s.mu.Lock()
		if s.closed || s.downstreamChannel != nil || channel.Label() != realtimeDataChannelLabel {
			s.mu.Unlock()
			_ = channel.Close()
			return
		}
		s.downstreamChannel = channel
		s.mu.Unlock()
		s.upToDown.setDestination(channel)
		s.bindMediaSource(channel, s.downToUp)
	})
}

func (s *pionMediaSession) bindMediaSource(channel *webrtc.DataChannel, destination *mediaDataPipe) {
	channel.OnMessage(func(message webrtc.DataChannelMessage) {
		if destination == s.upToDown {
			s.usage.Load().observe(message.Data)
		}
		destination.enqueue(message.Data, message.IsString)
	})
	channel.OnError(func(err error) { go s.fail(&mediaDataWriteError{cause: err}) })
	channel.OnClose(func() { go s.fail(errors.New("realtime media event channel closed")) })
}

func (s *pionMediaSession) installAudioTracks() error {
	if s.liveAudio != nil {
		return s.offerLiveAudio()
	}
	toClient, errClient := s.addAudioSender(s.downstream, webrtc.RTPTransceiverDirectionSendrecv)
	if errClient != nil {
		return errClient
	}
	toUpstream, errUpstream := s.addAudioSender(s.upstream, webrtc.RTPTransceiverDirectionSendrecv)
	if errUpstream != nil {
		return errUpstream
	}
	s.bindMediaTracks(toClient, toUpstream)
	return nil
}

func (s *pionMediaSession) addAudioSender(peer *webrtc.PeerConnection, direction webrtc.RTPTransceiverDirection) (*webrtc.TrackLocalStaticRTP, error) {
	track, err := webrtc.NewTrackLocalStaticRTP(mediaOpusCodec, "audio", "codex-live")
	if err != nil {
		return nil, err
	}
	var sender *webrtc.RTPSender
	if direction == webrtc.RTPTransceiverDirectionSendonly {
		tr, err := peer.AddTransceiverFromTrack(track, webrtc.RTPTransceiverInit{Direction: direction})
		if err != nil {
			return nil, err
		}
		sender = tr.Sender()
	} else {
		sender, err = peer.AddTrack(track)
		if err != nil {
			return nil, err
		}
	}
	s.run(func() {
		for {
			if _, _, err := sender.ReadRTCP(); err != nil {
				return
			}
		}
	})
	return track, nil
}

func (s *pionMediaSession) bindMediaTracks(toClient, toUpstream *webrtc.TrackLocalStaticRTP) {
	s.downstream.OnTrack(func(source *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		if source.Kind() == webrtc.RTPCodecTypeVideo && s.video != nil {
			s.startVideo(source)
			return
		}
		if toUpstream != nil {
			s.startAudio(source, toUpstream)
		}
	})
	if toClient != nil {
		s.upstream.OnTrack(func(source *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
			s.startAudio(source, toClient)
		})
	}
}

func (s *pionMediaSession) startAudio(source *webrtc.TrackRemote, destination *webrtc.TrackLocalStaticRTP) {
	codec := source.Codec()
	if source.Kind() != webrtc.RTPCodecTypeAudio || !strings.EqualFold(codec.MimeType, webrtc.MimeTypeOpus) {
		return
	}
	s.run(func() {
		for {
			packet, _, errRead := source.ReadRTP()
			if errRead != nil {
				return
			}
			// A bundled source can switch payload types. Never relay video
			// through the Opus sender or outside the session video budget.
			if s.video != nil && packet.PayloadType != uint8(codec.PayloadType) {
				go s.fail(errors.New("unexpected realtime audio RTP payload type"))
				return
			}
			// RTP extension IDs are negotiated separately on the two peers.
			packet.Extension, packet.ExtensionProfile, packet.Extensions = false, 0, nil
			if errWrite := destination.WriteRTP(packet); errWrite != nil {
				go s.fail(&mediaDataWriteError{cause: errWrite})
				return
			}
		}
	})
}
