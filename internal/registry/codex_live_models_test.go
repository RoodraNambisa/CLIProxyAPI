package registry

import "testing"

func TestCodexRealtimeCatalog(t *testing.T) {
	// Pin the accepted request names independently of the registration table.
	want := []string{
		"gpt-live-transcribe", "gpt-realtime-whisper", "gpt-realtime-translate",
		"gpt-live-1", "gpt-live-1-codex", "gpt-live-1.1", "gpt-live-1.1-codex",
		"gpt-live-1.2", "gpt-live-1.2-codex", "gpt-realtime", "gpt-realtime-mini",
		"gpt-realtime-1.5", "gpt-realtime-2", "gpt-realtime-2.1", "gpt-realtime-2.1-mini",
		"gpt-realtime-2025-08-28", "gpt-realtime-mini-2025-12-15",
	}
	seen := make(map[string]bool)
	for _, info := range GetCodexRealtimeModels() {
		if seen[info.ID] || info.Type != CodexRealtimeModelType || info.Object != "model" || info.DisplayName == "" {
			t.Fatalf("incorrect or duplicate native model %q", info.ID)
		}
		seen[info.ID] = true
		info.ID = "custom-alias"
	}
	if len(seen) != len(want) {
		t.Fatalf("expected %d names, got %v", len(want), seen)
	}
	for _, name := range want {
		if !seen[name] || !IsCodexRealtimeModel(name) {
			t.Errorf("missing realtime model %s", name)
		}
	}
	for _, info := range GetCodexRealtimeModels() {
		if !seen[info.ID] {
			t.Errorf("credential alias changed another registration to %q", info.ID)
		}
	}
}

func TestCodexRealtimeTransportMatrix(t *testing.T) {
	list := CodexRealtimeCapabilities()
	if len(list) != len(GetCodexRealtimeModels()) {
		t.Fatal("transport catalog is stale")
	}
	direct := map[string]bool{"gpt-realtime": true, "gpt-realtime-mini": true, "gpt-realtime-1.5": true, "gpt-realtime-2": true, "gpt-realtime-2.1": true, "gpt-realtime-2.1-mini": true, "gpt-realtime-2025-08-28": true, "gpt-realtime-mini-2025-12-15": true}
	for _, model := range list {
		cap := CodexRealtimeModel(model.ID)
		speech := model.ID == "gpt-live-transcribe" || model.ID == "gpt-realtime-whisper" || model.ID == "gpt-realtime-translate"
		if cap != model || cap.WebRTC == speech || (cap.Protocol != "") != speech || cap.WebSocket != (speech || direct[model.ID] || model.ID == CodexLiveModelID) {
			t.Errorf("incorrect transport: %+v", cap)
		}
		if (cap.WebRTCModel != "" && (cap.ID != CodexRealtimeModelID || cap.WebRTCModel != CodexLiveModelID)) || (cap.WebSocketModel != "" && (cap.ID != CodexLiveModelID || cap.WebSocketModel != CodexRealtimeModelID)) {
			t.Errorf("unexpected legacy mapping: %+v", cap)
		}
	}
	list[0].ID = "private"
	if CodexRealtimeModel("private").WebRTC || CodexRealtimeModel("gpt-live-custom").WebSocket || CodexRealtimeModel("gpt-realtime-future").WebRTC {
		t.Fatal("invented native capability")
	}
}

func TestCodexRealtimeRegistrationChanges(t *testing.T) {
	r := GetGlobalRegistry()
	a, b := t.Name()+"-a", t.Name()+"-b"
	defer r.UnregisterClient(a)
	defer r.UnregisterClient(b)
	name := t.Name() + "/voice"
	put := func(client, provider, source string) {
		r.RegisterClientPreservingState(client, provider, []*ModelInfo{{ID: name, UpstreamID: source}})
	}
	assert := func(only, rtc, ws bool) {
		t.Helper()
		if a, b, c := r.RealtimeRoute(name); a != only || b != rtc || c != ws {
			t.Fatalf("routes %v %v %v, want %v %v %v", a, b, c, only, rtc, ws)
		}
	}
	put(a, "codex", "gpt-live-transcribe")
	assert(true, false, true)
	put(a, "codex", "gpt-live-1.2")
	assert(true, true, false)
	put(b, "codex", "gpt-realtime")
	assert(true, true, true)
	put(b, "codex", "text")
	assert(false, true, false)
	if !r.ClientUsesRealtime(a, name+"(high)") || r.ClientUsesRealtime(b, name) {
		t.Fatal("mixed text registration misclassified")
	}
	put(a, "other", "text")
	assert(false, false, false)
	put(a, "codex", "gpt-realtime-2.1")
	assert(false, true, true)
	r.UnregisterClient(b)
	assert(true, true, true)
	r.UnregisterClient(a)
	assert(false, false, false)
	if _, ok := r.realtime.Load(name); ok {
		t.Fatal("removed registration retained")
	}
}

func BenchmarkCodexRealtimeLookup(b *testing.B) {
	r := GetGlobalRegistry()
	const id = "bench-codex-realtime"
	r.RegisterClient(id, "codex", append(GetCodexRealtimeModels(), &ModelInfo{ID: "text-model", Type: "codex"}))
	b.Cleanup(func() { r.UnregisterClient(id) })
	b.Run("text-eligibility", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if r.ClientUsesRealtime(id, "text-model") {
				b.Fatal("text alias classified as audio")
			}
		}
	})
	b.Run("native-selection", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if !r.ClientRealtimeModel(id, "gpt-realtime-2.1").WebSocket {
				b.Fatal("lost native route")
			}
		}
	})
	b.Run("mismatch-precheck", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, rtc, ws := r.RealtimeRoute("gpt-live-1.2"); !rtc || ws {
				b.Fatal("incorrect protocol")
			}
		}
	})
}
