package auth

import (
	"context"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// streamBodies owns the two read-only slices shared by model attempts. The
// release callback may run during a dispatch or after bootstrap. It must not
// edit a request struct while the provider is reading it.
type streamBodies struct {
	controller *core.RequestBodyReleaseController
	payload    core.ReleasableBytes
	original   core.ReleasableBytes
	unregister func()
}

func holdStreamBodies(ctx context.Context, req *core.Request, opts *core.Options) *streamBodies {
	if len(req.Payload) == 0 && len(opts.OriginalRequest) == 0 {
		return nil
	}
	controller := requestReleaseController(ctx, *opts)
	if controller == nil || controller.LogOnly() {
		return nil
	}
	b := &streamBodies{controller: controller}
	b.payload.Replace(req.Payload)
	b.original.Replace(opts.OriginalRequest)
	req.Payload, opts.OriginalRequest = nil, nil
	b.unregister = controller.RegisterReleaseCallback(func([]byte) { b.release() })
	return b
}

func (b *streamBodies) release() {
	b.payload.Release()
	b.original.Release()
}

func (b *streamBodies) close() {
	b.unregister()
	b.release()
}

func (b *streamBodies) load(req *core.Request, opts *core.Options) bool {
	req.Payload, opts.OriginalRequest = b.payload.Bytes(), b.original.Bytes()
	// Release is published before callbacks run. Do not start a retry from
	// either slice if the controller retired while taking this snapshot.
	return b.controller.Replayable()
}

// Only session feedback may need the original after acceptance. A custom
// selector sees it when it is still available, never after a real release.
func (b *streamBodies) feedbackBody() []byte {
	original := b.original.Bytes()
	if !b.controller.Replayable() {
		return nil
	}
	return original
}
