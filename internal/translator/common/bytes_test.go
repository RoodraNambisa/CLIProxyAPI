package common

import "testing"

func TestSSEEventDataConcatenation(t *testing.T) {
	first := SSEEventData("response.output_text.delta", []byte(`{"delta":"}data: }event:"}`))
	last := SSEEventData("response.completed", []byte(`{"response":{}}`))
	want := "event: response.output_text.delta\ndata: " + `{"delta":"}data: }event:"}` + "\n\n" +
		"event: response.completed\ndata: " + `{"response":{}}` + "\n\n"
	if got := string(append(first, last...)); got != want {
		t.Fatalf("joined SSE = %q, want %q", got, want)
	}
}
