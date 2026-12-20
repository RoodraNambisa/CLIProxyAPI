package responses

import "testing"

func TestCodexResponsesPreservesEmptyMetadataFrames(t *testing.T) {
	var state any
	var got []byte
	for _, line := range []string{"event: response.failed", "", ": heartbeat", "", "event: response.completed", `data: {"type":"response.completed"}`, ""} {
		for _, chunk := range ConvertCodexResponseToOpenAIResponses(t.Context(), "", nil, nil, []byte(line), &state) {
			got = append(got, chunk...)
		}
	}
	const want = "event: response.failed\n\n: heartbeat\n\nevent: response.completed\ndata: {\"type\":\"response.completed\"}\n\n"
	if string(got) != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
