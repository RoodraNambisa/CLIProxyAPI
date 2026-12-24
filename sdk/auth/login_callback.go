package auth

import (
	"context"
	"fmt"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/callback"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/browser"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	log "github.com/sirupsen/logrus"
)

type callbackResult = callback.Result

func presentLoginURL(label string, port int, target string, noBrowser bool) {
	if !noBrowser {
		fmt.Printf("Opening browser for %s authentication\n", label)
		if !browser.IsAvailable() {
			log.Warn("No browser available; please open the URL manually")
		} else if err := browser.OpenURL(target); err == nil {
			return
		} else {
			log.Warn("Could not open browser; please open the URL manually")
		}
	}
	util.PrintSSHTunnelInstructions(port)
	fmt.Printf("Visit the following URL to continue authentication:\n%s\n", target)
}

type callbackWait struct {
	label      string
	timeout    time.Duration
	checkInput func(string) error
}

// Keep cancellation, expiry, browser return and optional manual input in
// one select. The caller owns the listener. No callback goroutine survives
// a prompt that finishes first. A user-supplied prompt may itself block.
func (wait callbackWait) receive(ctx context.Context, src callback.Source, opts *LoginOptions) (misc.OAuthCallback, error) {
	var empty misc.OAuthCallback
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	timeout := time.NewTimer(wait.timeout)
	defer timeout.Stop()
	var ask <-chan time.Time
	if opts.Prompt != nil {
		timer := time.NewTimer(15 * time.Second)
		defer timer.Stop()
		ask = timer.C
	}
	fromRedirect := func(result callback.Result) (misc.OAuthCallback, error) {
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		return misc.OAuthCallback{Code: result.Code, State: result.State, Error: result.Error}, nil
	}
	var input <-chan string
	var failed <-chan error
	for {
		select {
		case <-ctx.Done():
			return empty, ctx.Err()
		case <-src.Stopped:
			return empty, src.Err()
		case <-timeout.C:
			return empty, callback.ErrTimeout
		case res := <-src.Results:
			return fromRedirect(res)
		case <-ask:
			ask = nil
			select {
			case <-ctx.Done():
				return empty, ctx.Err()
			case <-src.Stopped:
				return empty, src.Err()
			case res := <-src.Results:
				return fromRedirect(res)
			default:
			}
			input, failed = misc.AsyncPrompt(opts.Prompt, "Paste the "+wait.label+" callback URL (or press Enter to keep waiting): ")
		case err := <-failed:
			return empty, err
		case raw := <-input:
			input, failed = nil, nil
			if err := ctx.Err(); err != nil {
				return empty, err
			}
			if wait.checkInput != nil {
				if err := wait.checkInput(raw); err != nil {
					return empty, err
				}
			}
			parsed, err := misc.ParseOAuthCallback(raw)
			if err != nil {
				return empty, err
			}
			if parsed != nil {
				return *parsed, nil
			}
		}
	}
}
