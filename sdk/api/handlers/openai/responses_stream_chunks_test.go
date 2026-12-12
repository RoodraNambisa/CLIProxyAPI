package openai

import (
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

func TestResponsesWebsocketSplitTerminal(t *testing.T) {
	for _, end := range []string{"response.completed", "response.cancelled", "response.canceled", "response.done"} {
		t.Run(end, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("GET", "/", nil)
			wire := []byte("event: " + end + "\r\ndata: {\"type\":\"" + end + "\",\"response\":{\"output\":[]}}\r\n\r\n")
			data := make(chan []byte, len(wire)+1)
			for i := range wire {
				data <- wire[i : i+1]
			}
			data <- wire
			close(data)
			output := &recordedResponsesWebsocketOutput{}
			handler := &OpenAIResponsesAPIHandler{}
			_, msg, err := handler.forwardResponsesWebsocket(c, output, func(...any) {}, data, nil, nil, "", nil)
			if err != nil || msg != nil || len(output.frames) != 1 || gjson.GetBytes(output.frames[0], "type").Str != end {
				t.Fatalf("frames=%q msg=%v err=%v", output.frames, msg, err)
			}
		})
	}
}
