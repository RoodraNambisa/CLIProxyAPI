package live

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

type usageSink struct {
	manager *usage.Manager
	records chan usage.Record
	t       *testing.T
}

func (s *usageSink) HandleUsage(ctx context.Context, record usage.Record) {
	if ctx.Value("gin") != nil {
		s.t.Error("usage queue retained request context")
	}
	s.records <- record
}

func observeUsage(t *testing.T, h *Handler) *usageSink {
	t.Helper()
	s := &usageSink{manager: usage.NewManager(32), records: make(chan usage.Record, 64), t: t}
	s.manager.Register(s)
	h.usageManager = s.manager
	t.Cleanup(func() {
		h.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := s.manager.StopAndDrain(ctx); err != nil {
			t.Error(err)
		}
		if len(s.records) != 0 {
			t.Errorf("%d unexpected usage records", len(s.records))
		}
	})
	return s
}

func (s *usageSink) next() usage.Record {
	s.t.Helper()
	return receiveMediaValue(s.t, s.records)
}

func (s *usageSink) empty() {
	s.t.Helper()
	if err := s.manager.Barrier(s.t.Context()); err != nil {
		s.t.Fatal(err)
	}
	if len(s.records) != 0 {
		s.t.Fatalf("%d unexpected usage records", len(s.records))
	}
}

func usageFixture(t *testing.T) (*sessionUsage, *usageSink) {
	h := NewHandler(nil, nil)
	sink := observeUsage(t, h)
	return &sessionUsage{
		manager: sink.manager, ctx: context.Background(),
		base: usage.Record{Model: "gpt-realtime-2.1", RequestedAt: time.Now(), UpstreamTransport: usage.TransportHTTP},
	}, sink
}

const realtimeDone = `{"type":"response.done","event_id":"first","response":{"id":"r1","model":"gpt-realtime-2.1","output":[{"text":"private text","audio":"private audio"}],"usage":{"input_tokens":63,"output_tokens":12,"total_tokens":75,"input_token_details":{"text_tokens":30,"audio_tokens":25,"image_tokens":8,"cached_tokens":20,"cached_tokens_details":{"text_tokens":12,"audio_tokens":8,"image_tokens":0}},"output_token_details":{"text_tokens":4,"audio_tokens":7,"image_tokens":1}}}}`
const delegatedDone = `{"type":"response.event","delegation_id":"d1","event":{"type":"response.completed","response":{"id":"r2","model":"gpt-6-luna","usage":{"input_tokens":34,"output_tokens":8,"input_tokens_details":{"cached_tokens":20,"image_tokens":10,"cached_tokens_details":{"image_tokens":3}},"output_tokens_details":{"reasoning_tokens":4}}}}}`
const rtcClosed = `{"type":"session.closed","usage":{"audio_duration_ms":8800}}`

func TestSessionUsageRealtimeTokens(t *testing.T) {
	e, ok := parseUsageEvent([]byte(realtimeDone))
	if !ok || e.delegated || e.status != "reported" || e.detail.ResponseModel != "gpt-realtime-2.1" {
		t.Fatal("missing Realtime terminal usage")
	}
	d := e.detail
	if d.InputTokens != 63 || d.OutputTokens != 12 || d.TotalTokens != 75 || d.CachedTokens != 20 {
		t.Fatal("inclusive usage was changed by modality or cache subsets")
	}
	for got, want := range map[*int64]int64{
		d.TextInputTokens: 30, d.AudioInputTokens: 25, d.ImageInputTokens: 8,
		d.TextOutputTokens: 4, d.AudioOutputTokens: 7, d.ImageOutputTokens: 1,
		d.CachedTextTokens: 12, d.CachedAudioTokens: 8, d.CachedImageTokens: 0,
	} {
		if got == nil || *got != want {
			t.Fatalf("missing token subset %d", want)
		}
	}
	for _, body := range []string{
		`{"type":"response.done","response":{"usage":{"input_tokens":2}}}`,
		`{"type":"response.output_audio.delta","delta":"private audio"}`,
		`{"type":"response.event","event":{"type":"response.output_text.delta","response":{"id":"r"}}}`,
		`{"type":"response.done","response":{"id":"r","usage":{}}`,
		realtimeDone + realtimeDone,
	} {
		if _, ok := parseUsageEvent([]byte(body)); ok {
			t.Fatal("accepted invalid or unrelated event")
		}
	}
	for _, tc := range []struct{ body, status string }{
		{`null`, "unknown"}, {`{}`, "unknown"},
		{`{"input_tokens":-1,"output_tokens":"2","total_tokens":1.7}`, "unknown"},
		{`{"input_tokens":0,"output_tokens":0}`, "reported"},
		{`{"input_token_details":{"cached_tokens":1}}`, "partial"},
	} {
		e, ok := parseUsageEvent([]byte(`{"type":"response.done","response":{"id":"r","usage":` + tc.body + `}}`))
		if !ok || e.status != tc.status || e.detail.TextInputTokens != nil {
			t.Fatalf("status=%q, want %q", e.status, tc.status)
		}
	}
}

func TestSessionUsageDuration(t *testing.T) {
	for _, tc := range []struct {
		name   string
		video  bool
		events []string
		want   usage.MediaUsage
	}{
		{"oauth", false, []string{rtcClosed, rtcClosed}, usage.MediaUsage{Kind: "live", Status: "reported", Seconds: 8.8, ActiveSeconds: 8.8}},
		{"public standby", false, []string{`{"type":"session.closed","usage":{"seconds":10,"active_seconds":6,"paused_seconds":4}}`}, usage.MediaUsage{Kind: "live", Status: "reported", Seconds: 10, ActiveSeconds: 6, StandbySeconds: 4}},
		{"short split", false, []string{`{"type":"session.closed","usage":{"seconds":10,"active_seconds":5,"paused_seconds":4}}`}, usage.MediaUsage{Kind: "live", Status: "partial", Seconds: 10, ActiveSeconds: 6, StandbySeconds: 4}},
		{"long split", false, []string{`{"type":"session.closed","usage":{"audio_duration_ms":10000,"active_duration_ms":7000,"standby_duration_ms":4000}}`}, usage.MediaUsage{Kind: "live", Status: "partial", Seconds: 10, ActiveSeconds: 6, StandbySeconds: 4}},
		{"fractional split", false, []string{`{"type":"session.closed","usage":{"audio_duration_ms":300,"active_duration_ms":100,"paused_duration_ms":200}}`}, usage.MediaUsage{Kind: "live", Status: "reported", Seconds: 0.3, ActiveSeconds: float64(0.3) - float64(0.2), StandbySeconds: 0.2}},
		{"public paused", false, []string{`{"type":"session.closed","usage":{"seconds":10,"paused_seconds":2}}`}, usage.MediaUsage{Kind: "live", Status: "reported", Seconds: 10, ActiveSeconds: 8, StandbySeconds: 2}},
		{"video unavailable", true, []string{rtcClosed}, usage.MediaUsage{Kind: "live", Status: "partial", Seconds: 8.8, ActiveSeconds: 8.8}},
		{"explicit seconds first", true, []string{`{"type":"session.closed","usage":{"seconds":15,"audio_duration_ms":8800,"standby_seconds":4,"video_duration_ms":2250}}`}, usage.MediaUsage{Kind: "live", Status: "reported", Seconds: 15, ActiveSeconds: 11, StandbySeconds: 4, VideoSeconds: 2.25}},
		{"explicit zero first", false, []string{`{"type":"session.closed","usage":{"seconds":0,"audio_duration_ms":8800}}`}, usage.MediaUsage{Kind: "live", Status: "reported"}},
		{"cumulative", false, []string{`{"type":"session.usage.updated","usage":{"seconds":12}}`, `{"type":"session.usage.updated","usage":{"seconds":15}}`, `{"type":"session.closed","usage":{"seconds":17}}`, rtcClosed}, usage.MediaUsage{Kind: "live", Status: "reported", Seconds: 17, ActiveSeconds: 17}},
		{"interrupted", false, []string{`{"type":"session.usage.updated","usage":{"seconds":15}}`, `{"type":"session.usage.updated","usage":{"seconds":12}}`}, usage.MediaUsage{Kind: "live", Status: "partial", Seconds: 15, ActiveSeconds: 15}},
		{"incomplete close", false, []string{`{"type":"session.usage.updated","usage":{"seconds":6}}`, `{"type":"session.closed"}`}, usage.MediaUsage{Kind: "live", Status: "partial", Seconds: 6, ActiveSeconds: 6}},
		{"no evidence", true, nil, usage.MediaUsage{Kind: "live", Status: "unknown"}},
		{"invalid", false, []string{`{"type":"session.closed","usage":{"seconds":-4,"audio_duration_ms":"12000"}}`}, usage.MediaUsage{Kind: "live", Status: "unknown"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, sink := usageFixture(t)
			m.video = tc.video
			for _, event := range tc.events {
				m.observe([]byte(event))
			}
			m.finish()
			m.finish()
			m.observe([]byte(rtcClosed))
			r := sink.next()
			if r.Auxiliary || r.Media == nil || *r.Media != tc.want || r.Detail != (usage.Detail{}) || r.Model != "gpt-realtime-2.1" {
				t.Fatalf("unexpected session metering: %+v", r.Media)
			}
		})
	}
}

func TestSessionUsageStandbyAndDelegation(t *testing.T) {
	m, sink := usageFixture(t)
	m.project = true
	start := time.Now()
	for _, step := range []struct {
		offset time.Duration
		body   string
	}{
		{0, `{"type":"session.started","session":{"wake_policy":{"type":"speech"}}}`},
		{2, `{"type":"session.resumed"}`},
		{3, `{"type":"session.paused"}`},
		{4, `{"type":"session.paused"}`},
		{6, `{"type":"session.resumed"}`},
		{7, `{"type":"session.usage.updated","usage":{"seconds":7}}`},
	} {
		e, ok := parseUsageEvent([]byte(step.body))
		if !ok {
			t.Fatal("missing session transition")
		}
		m.apply(e, start.Add(step.offset*time.Second))
	}
	sink.empty()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { m.observe([]byte(delegatedDone)) })
	}
	wg.Wait()
	r := sink.next()
	d := r.Detail
	if !r.Auxiliary || r.AuthRequestSlotConsumed || r.Model != "gpt-6-luna" || d.TotalTokens != 42 || d.ReasoningTokens != 4 || d.CachedTokens != 20 || d.CachedImageTokens == nil || *d.CachedImageTokens != 3 || r.Media != nil {
		t.Fatal("delegated allocation or cost dimensions changed")
	}
	m.observe([]byte(`{"type":"session.closed","usage":{"seconds":10}}`))
	r = sink.next()
	if r.Auxiliary || !r.Media.Project || r.Media.Status != "estimated" || r.Media.ActiveSeconds != 5 || r.Media.StandbySeconds != 5 || r.Media.Seconds != 10 {
		t.Fatal("standby and active portions must partition the cumulative duration")
	}
	m.finish()
}

func TestSessionUsageTokensExcludeSessionDuration(t *testing.T) {
	for _, end := range []string{"closed", "interrupted"} {
		t.Run(end, func(t *testing.T) {
			m, sink := usageFixture(t)
			m.observe([]byte(`{"type":"session.usage.updated","usage":{"seconds":2}}`))
			m.observe([]byte(realtimeDone))
			if r := sink.next(); r.Auxiliary || r.Media.Kind != "realtime" || r.Detail.TotalTokens != 75 {
				t.Fatal("missing primary token report")
			}
			if end == "closed" {
				m.observe([]byte(rtcClosed))
				if !m.upstreamClosed() {
					t.Fatal("token metering suppressed the terminal signal")
				}
			}
			m.observe([]byte(delegatedDone))
			if r := sink.next(); !r.Auxiliary || r.Model != "gpt-6-luna" || r.Detail.TotalTokens != 42 {
				t.Fatal("unexpected duration or missing delegated tokens")
			}
			m.finish()
			sink.empty()
		})
	}
}

func TestSessionUsageReorderWindow(t *testing.T) {
	for _, outcome := range []string{"tokens", "timer", "release", "single"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m, sink := usageFixture(t)
				m.dual.Store(outcome != "single")
				m.observe([]byte(rtcClosed))
				if !m.upstreamClosed() {
					t.Fatal("terminal signal delayed with accounting")
				}
				if outcome != "single" {
					sink.empty()
					time.Sleep(usageReorderWindow / 2)
					m.observe([]byte(rtcClosed))
					m.observe([]byte(`{"type":"session.usage.updated","usage":{"seconds":99}}`))
					m.observe([]byte(delegatedDone))
					if r := sink.next(); !r.Auxiliary || r.Detail.TotalTokens != 42 {
						t.Fatal("delegated report delayed or displaced")
					}
				}
				switch outcome {
				case "tokens":
					m.observe([]byte(realtimeDone))
					m.observe([]byte(realtimeDone))
				case "release":
					m.finish()
				case "timer":
					time.Sleep(usageReorderWindow / 2)
				}
				synctest.Wait()
				if len(sink.records) != 1 {
					t.Fatalf("expected exactly one primary by %s", outcome)
				}
				r := sink.next()
				if r.Auxiliary || r.Media == nil || r.Media.Status != "reported" {
					t.Fatal("primary usage lost its final status")
				}
				if outcome == "tokens" {
					if r.Media.Kind != "realtime" || r.Detail.TotalTokens != 75 {
						t.Fatal("later tokens lost to duration")
					}
				} else if r.Media.Kind != "live" || r.Media.Seconds != 8.8 || r.Latency != 0 {
					t.Fatal("terminal snapshot or original close timestamp changed")
				}
				time.Sleep(2 * usageReorderWindow)
				m.observe([]byte(realtimeDone))
				m.finish()
				sink.empty()
			})
		})
	}
}

func TestSessionUsageInterruptedTurn(t *testing.T) {
	m, sink := usageFixture(t)
	m.base.UpstreamTransport = usage.TransportWebSocket
	m.observe([]byte(`{"type":"response.created","response":{"id":"r1"}}`))
	m.observe([]byte(realtimeDone))
	r := sink.next()
	raw, err := json.Marshal(r)
	if err != nil || bytes.Contains(raw, []byte("private")) || r.Media.Status != "reported" {
		t.Fatal("usage should contain numeric evidence only")
	}
	m.observe([]byte(`{"type":"response.created","response":{"id":"r2"}}`))
	m.finish()
	if r := sink.next(); r.Media.Status != "unknown" || !r.Auxiliary {
		t.Fatal("unsettled response lost or counted as an extra request")
	}
}

func TestSessionUsageQueuePressure(t *testing.T) {
	// Occupy the dispatcher and every queue slot until after forwarding.
	gate := make(chan usage.Record)
	blocked := &usageSink{t: t, records: gate}
	manager := usage.NewManager(1)
	manager.Register(blocked)
	m := &sessionUsage{manager: manager, ctx: context.Background()}
	defer manager.Stop()
	manager.Publish(t.Context(), usage.Record{})
	manager.Publish(t.Context(), usage.Record{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.observe([]byte(realtimeDone))
		m.observe([]byte(realtimeDone))
		m.observe([]byte(rtcClosed))
	}()
	receiveMediaValue(t, done)
	if len(m.pending) != 1 {
		t.Fatal("duplicated buffered usage or lost the turn")
	}
	receiveMediaValue(t, gate)
	receiveMediaValue(t, gate)
	m.finish()
	r := receiveMediaValue(t, gate)
	if r.Media == nil || r.Media.Kind != "realtime" || r.Detail.TotalTokens != 75 || r.Auxiliary {
		t.Fatal("queue pressure lost token evidence or substituted session duration")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := manager.StopAndDrain(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSessionUsageFrameBound(t *testing.T) {
	m, sink := usageFixture(t)
	var f usageFrame
	chunk := bytes.Repeat([]byte("x"), 32<<10)
	for range 50 {
		if n, err := f.Write(chunk); n != len(chunk) || err != nil || len(f.data) > mediaDataMessageMaxSize {
			t.Fatal("oversized frame changed forwarding or exceeded the sampling bound")
		}
	}
	f.complete(m)
	for _, b := range []byte(realtimeDone) {
		_, _ = f.Write([]byte{b})
	}
	f.complete(m)
	if !bytes.Equal(f.data[:cap(f.data)], make([]byte, cap(f.data))) {
		t.Fatal("frame contents retained between events")
	}
	if r := sink.next(); r.Detail.TotalTokens != 75 {
		t.Fatal("fragmented response missing after large frame")
	}
	m.finish()
}

func TestSessionUsageFrameTerminalSplits(t *testing.T) {
	var frame usageFrame
	for _, event := range []string{
		realtimeDone, delegatedDone, rtcClosed,
		`{"type":"session.\u0063losed","usage":{"seconds":2}}`,
		`{"event_id":"abc", "type" : "session.closed","usage":{"seconds":2}}`,
		`{"nested":{"type":"response.output_audio.delta"},"type":"session.closed","usage":{"seconds":2}}`,
	} {
		data := []byte(event)
		for split := 0; split <= len(data); split++ {
			_, _ = frame.Write(data[:split])
			_, _ = frame.Write(data[split:])
			if frame.skip || !bytes.Equal(frame.data, data) {
				t.Fatalf("lost terminal event at split %d of %d", split, len(data))
			}
			frame.complete(nil)
		}
	}
}

func TestSessionUsageFrameReader(t *testing.T) {
	m, sink := usageFixture(t)
	var frame usageFrame
	for i, event := range []string{`{"type":"response.output_audio.delta","delta":"a"}`, rtcClosed} {
		frame.source = iotest.DataErrReader(bytes.NewBufferString(event))
		buf := make([]byte, len(event))
		n, err := frame.Read(buf)
		if n != len(event) || err != io.EOF || string(buf) != event || frame.skip != (i == 0) {
			t.Fatal("sampler changed the final read or misclassified the frame")
		}
		frame.complete(m)
		if frame.source != nil {
			t.Fatal("sampler retained the previous reader")
		}
	}
	if r := sink.next(); r.Media == nil || r.Media.Seconds != 8.8 {
		t.Fatal("final read lost duration")
	}
	m.finish()
}

func BenchmarkSessionUsageFrames(b *testing.B) {
	audio := append([]byte(`{"type":"response.output_audio.delta","delta":"`), bytes.Repeat([]byte("a"), 32768)...)
	audio = append(audio, '"', '}')
	b.Run("audioDelta32KiB", func(b *testing.B) {
		var frame usageFrame
		b.ReportAllocs()
		for b.Loop() {
			_, _ = frame.Write(audio[:2048])
			_, _ = frame.Write(audio[2048:])
			frame.complete(nil)
		}
	})
	b.Run("audioDeltaReader32KiB", func(b *testing.B) {
		var frame usageFrame
		var source bytes.Reader
		b.ReportAllocs()
		for b.Loop() {
			source.Reset(audio)
			frame.source = &source
			n, err := io.Copy(io.Discard, &frame)
			if err != nil || n != int64(len(audio)) || !frame.skip {
				b.Fatal("incomplete audio relay or missing fast path")
			}
			frame.complete(nil)
		}
	})
	b.Run("finalDuration", func(b *testing.B) {
		frame := []byte(`{"type":"session.closed","usage":{"audio_duration_ms":8800}}`)
		b.ReportAllocs()
		for b.Loop() {
			if e, ok := parseUsageEvent(frame); !ok || e.duration.seconds == nil {
				b.Fatal("missing duration")
			}
		}
	})
}

func TestSessionUsageKeepsServiceDispatcherAfterSignalingEnds(t *testing.T) {
	queue := usage.NewManager(3)
	sink := &usageSink{manager: queue, records: make(chan usage.Record, 3), t: t}
	queue.Register(sink)
	handler := NewHandlerWithUsage(&config.Config{}, nil, queue)
	defer handler.Close()
	ctx, cancel := context.WithCancel(t.Context())
	session := handler.newSessionUsage(ctx, &auth.Auth{ID: "local", Provider: "codex"}, "example", usage.TransportWebSocket, false)
	cancel()
	if usage.ManagerFromContext(session.ctx) != queue || session.ctx.Err() != nil {
		t.Fatal("session retained the signaling context or lost its owner")
	}
	session.observe([]byte(realtimeDone))
	session.finish()
	if err := queue.StopAndDrain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(sink.records) != 1 || (<-sink.records).Detail.TotalTokens != 75 {
		t.Fatal("incorrect session usage")
	}
}
