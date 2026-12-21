package management

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/imagetasks"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestGetChatGPTWebImageTasksReturnsBoundedSnapshot(t *testing.T) {
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/v0/management/chatgpt-web/image-tasks", nil)
	(&Handler{}).GetChatGPTWebImageTasks(ctx)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
}

func TestCancelChatGPTWebImageTaskRejectsUnknownID(t *testing.T) {
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Params = gin.Params{{Key: "id", Value: "missing"}}
	ctx.Request = httptest.NewRequest(http.MethodDelete, "/v0/management/chatgpt-web/image-tasks/missing", nil)
	(&Handler{}).CancelChatGPTWebImageTask(ctx)
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404: %s", recorder.Code, recorder.Body.String())
	}
}

type managedImageTasks struct {
	coreauth.ProviderExecutor
	jobs *imagetasks.Registry
}

func (*managedImageTasks) Identifier() string { return "chatgpt-web" }
func (m *managedImageTasks) ChatGPTWebImageTasksSnapshot() imagetasks.ListSnapshot {
	return m.jobs.Snapshot()
}
func (m *managedImageTasks) CancelChatGPTWebImageTask(id string) (imagetasks.CancelResult, bool) {
	return m.jobs.Cancel(id)
}

func TestManagementImageTaskViewFollowsBoundManager(t *testing.T) {
	owner, peer := coreauth.NewManager(nil, nil, nil), coreauth.NewManager(nil, nil, nil)
	jobs := imagetasks.NewRegistry(nil)
	defer jobs.Close()
	owner.RegisterExecutor(&managedImageTasks{jobs: jobs})
	peer.RegisterExecutor(&managedImageTasks{jobs: imagetasks.NewRegistry(nil)})
	task, handle := jobs.Begin(t.Context(), "sample")
	defer handle.Finish()
	id := jobs.Snapshot().Tasks[0].ID
	h := &Handler{authManager: peer}
	r := gin.New()
	r.GET("/tasks", h.GetChatGPTWebImageTasks)
	r.DELETE("/tasks/:id", h.CancelChatGPTWebImageTask)
	request := func(method, path string, status int, visible bool) {
		t.Helper()
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
		if rec.Code != status || strings.Contains(rec.Body.String(), id) != visible {
			t.Fatalf("task visibility via %s, status %d", method, rec.Code)
		}
	}
	request(http.MethodGet, "/tasks", 200, false)
	request(http.MethodDelete, "/tasks/"+id, 404, false)
	if task.Err() != nil {
		t.Fatal("unrelated task canceled")
	}
	h.SetAuthManager(owner)
	request(http.MethodGet, "/tasks", 200, true)
	request(http.MethodDelete, "/tasks/"+id, 202, true)
	if context.Cause(task) != imagetasks.ErrCanceledByAdmin {
		t.Fatal("owner did not cancel the task")
	}
	h.SetAuthManager(nil)
	request(http.MethodGet, "/tasks", 200, false)
	request(http.MethodDelete, "/tasks/"+id, 404, false)
}
