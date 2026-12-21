package helps

import (
	"context"
	"sync"

	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// ImageResources owns the gates, byte budget and spool counters shared by
// the HTTP handler and its web executor. A lease pins these resources across
// reloads and across parallel work for the same request.
type ImageResources struct {
	spoolOnce  sync.Once
	spoolSlots chan struct{}
	poll       imagePollMetrics
	protocol   imageProtocolMetrics
	Admissions *core.ImageAdmissions
	Memory     *ChatGPTWebImageMemoryAdmission
	spool      chatGPTWebImageSpoolTracker
}

func NewImageResources() *ImageResources {
	return &ImageResources{Admissions: core.NewImageAdmissions(), Memory: NewChatGPTWebImageMemoryAdmission(defaultChatGPTWebImageMemoryBytes)}
}

var defaultImageResources = &ImageResources{Admissions: core.DefaultImageAdmissions(), Memory: NewChatGPTWebImageMemoryAdmission(defaultChatGPTWebImageMemoryBytes)}

func DefaultImageResources() *ImageResources { return defaultImageResources }

type imageResourceProvider interface{ ImageResources() *ImageResources }

// ImageResourcesFor returns the runtime bound to the web executor.
// Standalone handlers and hosts without a web executor keep SDK defaults.
func ImageResourcesFor(manager *auth.Manager) *ImageResources {
	if manager != nil {
		if executor, ok := manager.Executor("chatgpt-web"); ok {
			if owner, ok := executor.(imageResourceProvider); ok {
				if r := owner.ImageResources(); r != nil {
					return r
				}
			}
		}
	}
	return defaultImageResources
}

func (r *ImageResources) NewLeaseSet() *ChatGPTWebImageMemoryLeaseSet {
	return &ChatGPTWebImageMemoryLeaseSet{owner: r}
}

func (r *ImageResources) NewChildLeaseSet(inputBytes int64) *ChatGPTWebImageMemoryLeaseSet {
	return &ChatGPTWebImageMemoryLeaseSet{owner: r, externallyHeldBytes: max(inputBytes, 0)}
}

func (r *ImageResources) BeginSpool() *ChatGPTWebImageSpoolFile { return r.spool.begin() }
func (r *ImageResources) SpoolSnapshot() ChatGPTWebImageSpoolRuntimeSnapshot {
	return r.spool.snapshot()
}

func (leases *ChatGPTWebImageMemoryLeaseSet) Resources() *ImageResources {
	if leases != nil && leases.owner != nil {
		return leases.owner
	}
	return defaultImageResources
}

type imageResourcesKey struct{}

// WithImageResources carries only the shared limits, never a request body,
// credential or active lease. Detached poll contexts use this explicitly.
func WithImageResources(ctx context.Context, r *ImageResources) context.Context {
	if r == nil {
		return ctx
	}
	return context.WithValue(ctx, imageResourcesKey{}, r)
}

func RequestImageResources(ctx context.Context) *ImageResources {
	if ctx != nil {
		if leases := ChatGPTWebImageMemoryLeaseSetFromContext(ctx); leases != nil {
			return leases.Resources()
		}
		if owner, ok := ctx.Value(imageResourcesKey{}).(*ImageResources); ok && owner != nil {
			return owner
		}
	}
	return defaultImageResources
}

func (r *ImageResources) TryAcquireSpool() (func(), bool) {
	r.spoolOnce.Do(func() { r.spoolSlots = make(chan struct{}, max(1, r.Memory.Snapshot().QueueLimit)) })
	select {
	case r.spoolSlots <- struct{}{}:
		return sync.OnceFunc(func() { <-r.spoolSlots }), true
	default:
		return nil, false
	}
}
