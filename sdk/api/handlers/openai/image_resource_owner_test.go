package openai

import (
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type imageResourceFixture struct {
	auth.ProviderExecutor
	resources *helps.ImageResources
}

func (*imageResourceFixture) Identifier() string                      { return "chatgpt-web" }
func (r *imageResourceFixture) ImageResources() *helps.ImageResources { return r.resources }

func TestImageRequestPinsResourcesAcrossReplacement(t *testing.T) {
	manager := auth.NewManager(nil, nil, nil)
	svc := NewOpenAIImagesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager))
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	original := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"prompt":"example"}`))
	original.ContentLength = -1
	c.Request = original
	a, b := helps.NewImageResources(), helps.NewImageResources()
	manager.RegisterExecutor(&imageResourceFixture{resources: a})
	end := svc.beginImageRequestTrace(c)
	manager.RegisterExecutor(&imageResourceFixture{resources: b})
	if !svc.admitImageRequest(c) {
		t.Fatal("image rejected")
	}
	defer releaseImageRequestMemory(c)
	defer c.Request.Body.Close()
	end()
	if original != c.Request || imageResources(c) != a {
		t.Fatal("HTTP body or budget owner changed")
	}
	if a.SpoolSnapshot().CurrentFiles != 1 || b.SpoolSnapshot().CurrentFiles != 0 || a.Memory.Snapshot().ProcessingBytes <= 0 || b.Memory.Snapshot().ProcessingBytes != 0 {
		t.Fatal("new executor charged for an older request")
	}
	if a.Admissions.PhaseSnapshot()[core.ImagePhaseRequestTotal].Count != 1 || b.Admissions.PhaseSnapshot()[core.ImagePhaseRequestTotal].Count != 0 {
		t.Fatal("request observations crossed services")
	}
	if err := original.Body.Close(); err != nil {
		t.Fatal(err)
	}
	releaseImageRequestMemory(c)
	if a.SpoolSnapshot().CurrentFiles != 0 || a.Memory.Snapshot().ProcessingBytes != 0 {
		t.Fatal("original budget retained a release")
	}
}
