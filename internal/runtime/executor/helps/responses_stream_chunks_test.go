package helps

import "testing"

func TestResponsesTerminalTrackerSplitAndCancel(t *testing.T) {
	for _, tc := range []struct {
		body string
		want bool
	}{
		{"event: response.completed\r\ndata: {\"type\":\"response.completed\",\"response\":{}}\r\n\r\n", true},
		{`{"type":"response.done","response":{"status":"completed"}}`, true},
		{"data: {\"type\":\"response.incomplete\",\n: ping\ndata: \"response\":{}}\n\n", true},
		{"", false}, {"data: [DONE]\n\n", false},
		{`data: {"type":"response.completed","response":{"status":"cancelled"}}`, false},
		{`data: {"type":"response.completed","response":{"error":{"code":"no"}}}`, false},
		{`{"type":"response.output_text.delta","delta":"\"response.completed\""}`, false},
		{`{"type":"response.completed","response":{`, false},
	} {
		for split := 0; split <= len(tc.body); split++ {
			var detector ResponsesTerminalTracker
			for _, chunk := range []string{tc.body[:split], tc.body[split:]} {
				if err := detector.Observe([]byte(chunk)); err != nil {
					t.Fatal(err)
				}
			}
			if detector.Seen != tc.want {
				t.Fatalf("split=%d body=%q seen=%t", split, tc.body, detector.Seen)
			}
		}
	}
}

func BenchmarkResponsesTerminalTracker(b *testing.B) {
	raw := []byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\"a\"}\n\n")
	var detector ResponsesTerminalTracker
	b.ReportAllocs()
	for b.Loop() {
		if err := detector.Observe(raw); err != nil {
			b.Fatal(err)
		}
	}
}
