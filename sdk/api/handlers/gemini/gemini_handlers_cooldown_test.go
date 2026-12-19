package gemini

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func TestGeminiClientCooldownStream(t *testing.T) {
	h := NewGeminiAPIHandler(handlers.NewBaseAPIHandlers(&config.SDKConfig{CooldownStatusCode: 529}, nil))
	for _, protocol := range []string{"sse", "raw", "interactions"} {
		for _, tc := range []struct {
			cause error
			code  string
		}{
			{&coreauth.Error{HTTPStatus: 429, Code: "model_cooldown", Message: "cooling down"}, "internal_server_error"},
			{errors.New("ordinary upstream limit"), "rate_limit_exceeded"},
		} {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
			c.Writer.Flush()
			errs := make(chan *interfaces.ErrorMessage, 1)
			errs <- &interfaces.ErrorMessage{StatusCode: 429, Error: tc.cause}
			var canceled error
			cancel := func(err error) { canceled = err }
			switch protocol {
			case "interactions":
				h.forwardInteractionsStream(c, c.Writer, cancel, nil, errs)
			case "sse":
				h.forwardGeminiStream(c, c.Writer, "", cancel, nil, errs)
			case "raw":
				h.forwardGeminiStream(c, c.Writer, "json", cancel, nil, errs)
			}
			body := recorder.Body.String()
			if recorder.Code != 200 || !strings.Contains(body, `"code":"`+tc.code+`"`) || canceled != tc.cause ||
				(protocol != "raw") != strings.Contains(body, "event: error") {
				t.Errorf("%s: status=%d body=%s, want %s", protocol, recorder.Code, body, tc.code)
			}
		}
	}
}
