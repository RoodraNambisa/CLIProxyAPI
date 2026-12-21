package executor

import (
	"context"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestWebImageResourcesFollowExecutor(t *testing.T) {
	a, b := auth.NewManager(nil, nil, nil), auth.NewManager(nil, nil, nil)
	x, y := NewChatGPTWebExecutor(nil, a), NewChatGPTWebExecutor(nil, b)
	a.RegisterExecutor(x)
	b.RegisterExecutor(y)
	t.Cleanup(func() { _ = a.CloseExecutors(); _ = b.CloseExecutors() })
	limits := func(n int) *config.Config {
		cfg := &config.Config{}
		cfg.Images.ChatGPTWeb.MaxInFlight = &n
		cfg.Images.ChatGPTWeb.MemoryCapacityMegabytes = new(n * 128)
		cfg.Images.ChatGPTWeb.AdmissionQueueSize = new(0)
		return cfg
	}
	x.UpdateConfig(limits(1))
	y.UpdateConfig(limits(2))
	ra, rb := helps.ImageResourcesFor(a), helps.ImageResourcesFor(b)
	if ra == rb || ra.Memory.Snapshot().CapacityBytes != 128<<20 || rb.Memory.Snapshot().CapacityBytes != 256<<20 {
		t.Error("different web executors share one memory limit")
	}
	xctx := helps.WithChatGPTWebImageMemoryLeaseSet(context.Background(), ra.NewLeaseSet())
	release, err := x.acquireChatGPTWebImageLifecycle(xctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	y.UpdateConfig(limits(3))
	if ra.Admissions.ExecutionSnapshot().Limit != 1 || rb.Admissions.ExecutionSnapshot().Limit != 3 || ra.Admissions.ExecutionSnapshot().Active != 1 || rb.Admissions.ExecutionSnapshot().Active != 0 {
		t.Error("reloading one instance affected another image queue")
	}
	if again, err := x.acquireChatGPTWebImageLifecycle(xctx, nil); err == nil {
		again()
		t.Error("peer raised the first service's limit")
	}
	if got := helps.RequestImageResources(newChatGPTWebImageTaskPollContext(xctx)); got != ra {
		t.Fatal("poll changed resource owner")
	}
}
