package auth

import (
	"context"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestRoutingCapturesCredentialTargetBeforeContextReuse(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	options := []struct {
		key  string
		read func(context.Context) bool
	}{
		{sdkaccess.MetadataCredentialTargetRespectStatePolicy, sdkaccess.CredentialTargetRespectsStatePolicy},
		{sdkaccess.MetadataCredentialTargetRespectRequestLimit, sdkaccess.CredentialTargetRespectsRequestLimit},
		{sdkaccess.MetadataCredentialTargetResponseModelRewrite, sdkaccess.CredentialTargetRewritesResponseModel},
		{sdkaccess.MetadataCredentialTargetResponseGuard, sdkaccess.CredentialTargetAppliesResponseGuard},
	}
	for mask := -1; mask < 1<<len(options); mask++ {
		carrier := &gin.Context{}
		wantID := ""
		if mask >= 0 {
			wantID = "original"
		}
		carrier.Set(sdkaccess.CredentialTargetAuthIDContextKey, wantID)
		for i, o := range options {
			if mask&(1<<i) != 0 {
				carrier.Set(o.key, "true")
			}
		}
		parent := context.WithValue(context.Background(), "gin", carrier)
		ctx := manager.WithRoutingPolicySnapshot(sdkaccess.WithCredentialTargetSnapshot(parent))
		// Simulate Gin returning this carrier to the pool after a terminal chunk.
		carrier.Set(sdkaccess.CredentialTargetAuthIDContextKey, "other")
		for i, o := range options {
			if mask&(1<<i) == 0 {
				carrier.Set(o.key, "true")
			} else {
				carrier.Set(o.key, "false")
			}
		}
		if got := sdkaccess.CredentialTargetAuthID(parent); got != "other" {
			t.Fatalf("direct SDK target = %q", got)
		}
		ctx = manager.WithRoutingPolicySnapshot(sdkaccess.WithCredentialTargetSnapshot(ctx))
		if got := sdkaccess.CredentialTargetAuthID(ctx); got != wantID {
			t.Fatalf("mask %d: target changed to %q", mask, got)
		}
		for i, o := range options {
			if got := o.read(ctx); got != (mask >= 0 && mask&(1<<i) != 0) {
				t.Fatalf("mask %d: %s = %v", mask, o.key, got)
			}
		}
	}
}

func TestRoutingWithoutHTTPCarrier(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	for _, ctx := range []context.Context{nil, context.Background(), context.WithValue(context.Background(), "gin", (*gin.Context)(nil))} {
		snapshot := manager.WithRoutingPolicySnapshot(sdkaccess.WithCredentialTargetSnapshot(ctx))
		if sdkaccess.CredentialTargetAuthID(snapshot) != "" || sdkaccess.CredentialTargetRespectsRequestLimit(snapshot) {
			t.Fatal("unexpected target without authentication")
		}
	}
}

type streamContextExecutor struct {
	schedulerTestExecutor
	captured context.Context
}

func (e *streamContextExecutor) ExecuteStream(ctx context.Context, _ *Auth, _ core.Request, _ core.Options) (*core.StreamResult, error) {
	e.captured = ctx
	chunks := make(chan core.StreamChunk, 1)
	chunks <- core.SuccessfulStreamTerminalChunk()
	close(chunks)
	return &core.StreamResult{Chunks: chunks}, nil
}

func TestExecuteStreamDoesNotInheritLaterRequestTarget(t *testing.T) {
	const id = "stream-target"
	directory := registry.NewModelRegistry()
	directory.RegisterClient(id, "test", []*registry.ModelInfo{{ID: "registered"}})
	manager := newManagerWithRegistry(nil, nil, nil, directory)
	executor := &streamContextExecutor{}
	manager.RegisterExecutor(executor)
	ctx := WithSkipPersist(t.Context())
	if _, err := manager.Register(ctx, &Auth{ID: id, Provider: "test", Status: StatusActive}); err != nil {
		t.Fatal(err)
	}
	c := &gin.Context{}
	result, err := manager.ExecuteStream(context.WithValue(ctx, "gin", c), []string{"test"}, core.Request{Model: "registered"}, core.Options{Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
	}
	c.Set(sdkaccess.CredentialTargetAuthIDContextKey, "other")
	if executor.captured == nil || sdkaccess.CredentialTargetAuthID(executor.captured) != "" {
		t.Fatal("stream reads the next HTTP request")
	}
}
