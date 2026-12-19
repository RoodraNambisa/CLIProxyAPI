package openai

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

func TestOpenAIClientCooldownStream(t *testing.T) {
	base := handlers.NewBaseAPIHandlers(&config.SDKConfig{CooldownStatusCode: 529}, nil)
	for _, protocol := range []string{"chat", "responses", "codex"} {
		for _, tc := range []struct {
			status int
			cause  error
			code   string
		}{
			{429, &coreauth.Error{HTTPStatus: 429, Code: "model_cooldown", Message: "cooling down"}, "internal_server_error"},
			{429, errors.New("ordinary upstream limit"), "rate_limit_exceeded"},
			{403, errors.New("error code: 1010"), "unauthorized_client"},
		} {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
			c.Writer.Flush()
			msg := &interfaces.ErrorMessage{StatusCode: tc.status, Error: tc.cause}
			if protocol == "chat" {
				errs := make(chan *interfaces.ErrorMessage, 1)
				errs <- msg
				NewOpenAIAPIHandler(base).handleStreamResult(c, c.Writer, func(error) {}, nil, errs)
			} else {
				if protocol == "codex" {
					c.Request.Header.Set("Originator", "codex_cli_rs")
				}
				NewOpenAIResponsesAPIHandler(base).writePublicResponsesStreamError(c, c.Writer, msg)
			}
			body := recorder.Body.String()
			if recorder.Code != 200 || !strings.Contains(body, `"code":"`+tc.code+`"`) ||
				(protocol == "codex") != strings.Contains(body, "event: response.failed") ||
				msg.StatusCode != tc.status || msg.Error != tc.cause {
				t.Errorf("%s: status=%d body=%s, want %s", protocol, recorder.Code, body, tc.code)
			}
		}
	}
}
