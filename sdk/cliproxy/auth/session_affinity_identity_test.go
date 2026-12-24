package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func affinityCallerContext(t *testing.T, principal, allowed string) context.Context {
	t.Helper()
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/responses", nil)
	c.Request.Header.Set("Session-Id", "fixture-parent")
	if principal != "" {
		c.Set("apiKey", principal)
		c.Set("accessProvider", "fixture-authentication")
		c.Set("accessMetadata", map[string]string{"allowed_providers": allowed})
	}
	return context.WithValue(t.Context(), "gin", c)
}

func TestAffinityIdentityCapturesTrustedScopeAndDetachesBody(t *testing.T) {
	ctx := affinityCallerContext(t, "caller-a", "codex")
	parent := captureAffinityIdentity(ctx, core.Request{}, core.Options{})
	payload := []byte(`{"thread_id":"fixture-child","parent_thread_id":"fixture-parent"}`)
	opts := core.Options{OriginalRequest: payload, Metadata: map[string]any{"unknown": true}}
	frozen := withAffinityIdentity(ctx, core.Request{}, opts)
	if _, exists := opts.Metadata[affinityIdentityMetadataKey]; exists {
		t.Fatal("snapshot mutated caller metadata")
	}
	child := captureAffinityIdentity(ctx, core.Request{}, frozen)
	if child.identity.SessionID != "codex:fixture-child" || child.identity.ParentSessionID != parent.identity.SessionID || !child.identity.IsSubagent || child.scope != parent.scope {
		t.Fatal("child did not retain the scoped explicit parent")
	}
	clear(payload)
	frozen.OriginalRequest = nil
	if next := captureAffinityIdentity(affinityCallerContext(t, "caller-b", "xai"), core.Request{}, withAffinityIdentity(ctx, core.Request{}, frozen)); next != child {
		t.Fatal("released body or subsequent authentication state changed the logical request")
	}
	for _, other := range []context.Context{affinityCallerContext(t, "caller-b", "codex"), affinityCallerContext(t, "caller-a", "xai")} {
		otherParent := captureAffinityIdentity(other, core.Request{}, core.Options{})
		if scopedAffinityID(parent.scope, parent.identity.SessionID) == scopedAffinityID(otherParent.scope, otherParent.identity.SessionID) {
			t.Fatal("caller or authorization boundary was merged")
		}
	}
}

func TestAffinityIdentitySDKScopeAndUnverifiedFallback(t *testing.T) {
	anonymous := affinityCallerContext(t, "", "")
	c := anonymous.Value("gin").(*gin.Context)
	c.Request.Header.Set("X-Caller-Scope", "forged")
	opts := core.Options{OriginalRequest: []byte(`{"caller_scope":"forged"}`)}
	if got := captureAffinityIdentity(anonymous, core.Request{}, opts); got.scope != "" || got.identity.SessionID != "" {
		t.Fatal("unverified client data established a shared scope")
	}
	opts.Headers = http.Header{"Session-Id": {"sdk-session"}}
	opts.Metadata = map[string]any{core.CallerScopeMetadataKey: "caller/authorized-provider-set"}
	got := captureAffinityIdentity(t.Context(), core.Request{}, opts)
	if len(got.scope) != 64 || got.identity.SessionID != "codex:sdk-session" {
		t.Fatal("trusted SDK scope or headers were lost")
	}
	if scopedAffinityID("", "id") != "" || scopedAffinityID("scope", "") != "" || scopedAffinityID("a::b", "c") == scopedAffinityID("a", "b::c") {
		t.Fatal("scope framing permits an empty or ambiguous identity")
	}
	trusted := affinityCallerContext(t, "caller-a", "codex")
	first := captureAffinityIdentity(trusted, core.Request{}, opts)
	opts.Metadata[core.CallerScopeMetadataKey] = "changed-sdk-scope"
	if next := captureAffinityIdentity(trusted, core.Request{}, opts); next.scope != first.scope {
		t.Fatal("SDK metadata overrode middleware authentication")
	}
}

func TestSessionAliasSelectionBelongsToRoutingOwner(t *testing.T) {
	a := NewManagerWithIsolatedModels(nil, nil, nil)
	b := NewManagerWithIsolatedModels(nil, nil, nil)
	defer func() { _ = a.CloseExecutors(); _ = b.CloseExecutors() }()
	ctxA := a.WithRoutingPolicySnapshot(t.Context())
	ctxB := b.WithRoutingPolicySnapshot(ctxA)
	table := CodexAliasesFromContext(ctxA)
	if table == nil || table == CodexAliasesFromContext(ctxB) {
		t.Fatal("expected different routing owners")
	}
	for _, id := range []struct{ role, raw, alias string }{
		{"conversation", "root", "ref-root"},
		{"conversation", "child", "ref-child"},
		{"cache", "prompt", "ref-prompt"},
	} {
		table.Put(cache.CodexIdentityAlias{Role: id.role, Scope: "owner", Generation: "first", Original: id.raw, Mapped: id.alias})
	}
	a.SetSelector(&RoundRobinSelector{})
	ctxReloaded := a.WithRoutingPolicySnapshot(t.Context())
	if CodexAliasesFromContext(ctxReloaded) != table {
		t.Fatal("live owner lost aliases during selector reload")
	}

	headers := http.Header{"Session-Id": {"ref-root"}}
	if id := ExtractSessionID(headers, nil, nil); id != "codex:ref-root" {
		t.Fatal("unscoped SDK read used a live manager")
	}
	for _, test := range []struct {
		name   string
		ctx    context.Context
		prefix string
	}{
		{"original", ctxA, ""}, {"reloaded", ctxReloaded, ""}, {"other", ctxB, "ref-"}, {"unscoped", t.Context(), "ref-"},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := "codex:" + test.prefix + "root"
			child := "codex:" + test.prefix + "child"
			basic := &SessionAffinitySelector{}
			opts := core.Options{Headers: headers, OriginalRequest: []byte(`{"thread_id":"ref-child","parent_thread_id":"ref-root"}`), Metadata: map[string]any{core.CallerScopeMetadataKey: "caller"}}
			frozen := basic.withBasicAffinityIdentity(test.ctx, core.Request{}, opts)
			frozen.Headers = nil
			frozen.OriginalRequest = nil
			if id, _ := basic.sessionIDs(test.ctx, frozen); id != root {
				t.Fatalf("basic %q, want %q", id, root)
			}
			detailed := captureAffinityIdentity(test.ctx, core.Request{}, opts)
			if detailed.identity.SessionID != child || detailed.identity.ParentSessionID != root || !detailed.identity.IsSubagent {
				t.Fatalf("unexpected child %+v", detailed.identity)
			}
			fork := opts
			fork.OriginalRequest = []byte(`{"thread_id":"ref-child","forked_from_thread_id":"ref-root"}`)
			if got := captureAffinityIdentity(test.ctx, core.Request{}, fork).identity; !got.IsFork || got.SessionID != child || got.ParentSessionID != root {
				t.Fatalf("unexpected fork %+v", got)
			}
			key := []byte(`{"prompt_cache_key":"ref-prompt"}`)
			want := ExtractSessionID(nil, []byte(`{"prompt_cache_key":"`+test.prefix+`prompt"}`), nil)
			if id := SessionIDFromContext(test.ctx, nil, key, nil); id == "" || id != want {
				t.Fatal("prompt alias crossed owner")
			}
			explicit, ok := SessionResolver(test.ctx).ExtractGrokExplicitIdentity(nil, key, "")
			if !ok || explicit.SessionID != want {
				t.Fatal("explicit resolution differs from routing")
			}
		})
	}
}
