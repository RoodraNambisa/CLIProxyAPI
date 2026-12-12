package helps

import (
	"bytes"
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// CopilotToolReply holds the translated response, including any IDs generated
// by the downstream protocol translator. Published replies are immutable.
type CopilotToolReply struct {
	Response cliproxyexecutor.Response
	Chunks   []cliproxyexecutor.StreamChunk
}

func (r *CopilotToolReply) size() int {
	if r == nil {
		return 0
	}
	size := len(r.Response.Payload)
	for _, chunk := range r.Chunks {
		size += len(chunk.Payload) + 64 // Include the frame as well as its bytes.
	}
	return size
}

func (r *CopilotToolReply) Stream(ctx context.Context) *cliproxyexecutor.StreamResult {
	out := make(chan cliproxyexecutor.StreamChunk)
	go func() {
		defer close(out)
		for _, chunk := range r.Chunks {
			chunk.Payload = bytes.Clone(chunk.Payload)
			select {
			case out <- chunk:
			case <-ctx.Done():
				return
			}
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: r.Response.Headers.Clone(), Chunks: out}
}

type copilotToolAttempt struct {
	done  chan struct{} // Nil once the reply has been published.
	reply *CopilotToolReply
	size  int
}

type copilotToolRetries struct {
	mu       sync.Mutex
	finished []*copilotToolAttempt // Oldest completed reply first.
	bytes    int
}

type CopilotToolFinish func(reply *CopilotToolReply, completed bool) error

var errCopilotReplyUnavailable = copilot.AutoSelectionError{Status: http.StatusConflict, Detail: "the original tool-result reply is no longer available for replay"}

// BeginToolRetry runs only after the tool result has resolved to its original
// account, session and phase. The owner publishes once, after translation and
// private history capture. A failed attempt releases the key for another caller.
func (r *CopilotAutoRouter) BeginToolRetry(ctx context.Context, plan *CopilotAutoPlan, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, stream bool) (*CopilotToolReply, CopilotToolFinish, error) {
	scope := strings.Join([]string{
		req.Model, opts.SourceFormat.String(), cliproxyexecutor.ResponseFormatOrSource(opts).String(),
		opts.Alt, strconv.FormatBool(stream), strings.TrimSpace(opts.Headers.Get("Idempotency-Key")),
	}, "\x00")
	key := uuid.NewSHA1(plan.turn.interaction, []byte(scope))
	key = uuid.NewSHA1(key, req.Payload)
	if len(opts.OriginalRequest) > 0 && !bytes.Equal(opts.OriginalRequest, req.Payload) {
		key = uuid.NewSHA1(key, opts.OriginalRequest)
	}
	c := &r.toolRetries
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		c.mu.Lock()
		if prior := plan.tools.retries[key]; prior != nil {
			done := prior.done
			if done == nil {
				reply := prior.reply
				c.mu.Unlock()
				if reply == nil {
					return nil, nil, errCopilotReplyUnavailable
				}
				return reply, nil, nil
			}
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-done:
				continue
			}
		}
		attempt := &copilotToolAttempt{done: make(chan struct{})}
		if plan.tools.retries == nil {
			plan.tools.retries = make(map[uuid.UUID]*copilotToolAttempt)
		}
		plan.tools.retries[key] = attempt
		c.mu.Unlock()
		return nil, func(reply *CopilotToolReply, _ bool) error {
			size := reply.size()
			c.mu.Lock()
			defer c.mu.Unlock()
			close(attempt.done)
			attempt.done = nil
			if reply == nil {
				delete(plan.tools.retries, key)
				return nil
			}
			attempt.reply, attempt.size = reply, size
			c.bytes += size
			c.finished = append(c.finished, attempt)
			for len(c.finished) > 128 || c.bytes > 64<<20 {
				oldest := c.finished[0]
				c.finished[0] = nil
				c.finished = c.finished[1:]
				c.bytes -= oldest.size
				oldest.reply = nil // Keep the marker on the plan so an evicted call cannot run again.
			}
			return nil
		}, nil
	}
}
