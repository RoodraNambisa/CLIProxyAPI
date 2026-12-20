package chatgptweb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/fastschema/qjs"
)

type sentinelQJSInstance struct {
	runtime *sentinelQJSRuntime
	lease   *sentinelRuntimeLease
	ctx     context.Context
	mu      sync.Mutex
	closed  bool
}

func (manager *SentinelRuntimeManager) newSDKInstance(ctx context.Context, lease *sentinelRuntimeLease, request SentinelSDKRequest, source *sentinelSourceCacheEntry, bytecode []byte) (*sentinelQJSInstance, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if source == nil {
		return nil, errors.New("Sentinel SDK source is unavailable")
	}
	if err := manager.requireGeneration(source.generation); err != nil {
		return nil, err
	}
	bootstrap, err := manager.runtimeBootstrap(request, source)
	if err != nil {
		return nil, err
	}
	initializeCtx, cancelInitialize := context.WithTimeout(ctx, sentinelSDKInitializeTimeout)
	defer cancelInitialize()
	worker, err := lease.runtimeWorker(initializeCtx)
	if err != nil {
		return nil, err
	}
	isolatedRuntime, err := worker.newRuntime(initializeCtx, source.generation)
	if err != nil {
		return nil, err
	}
	instance := &sentinelQJSInstance{runtime: isolatedRuntime, lease: lease, ctx: ctx}
	bootstrapScript := "delete globalThis.navigator;globalThis.__sentinelBootstrap=JSON.parse(" + strconv.Quote(bootstrap) + ");"
	err = isolatedRuntime.run(initializeCtx, func(runtimeQJS *qjs.Runtime) error {
		if errBootstrap := evalSentinelQJS(runtimeQJS, "sentinel-bootstrap.js", bootstrapScript); errBootstrap != nil {
			return fmt.Errorf("initialize Sentinel SDK environment: %w", errBootstrap)
		}
		value, errEval := runtimeQJS.Eval("sentinel-sdk-runtime.bytecode", qjs.Bytecode(bytecode))
		if errEval != nil {
			return fmt.Errorf("load Sentinel SDK bytecode: %w", errEval)
		}
		if !safeFreeSentinelQJSValue(value) {
			return errors.New("release Sentinel SDK initialization value")
		}
		return nil
	})
	if err != nil {
		if !isolatedRuntime.close() {
			lease.markWorkerBroken()
		}
		return nil, err
	}
	return instance, nil
}

func (instance *sentinelQJSInstance) close() {
	if instance == nil {
		return
	}
	instance.mu.Lock()
	if instance.closed {
		instance.mu.Unlock()
		return
	}
	instance.closed = true
	runtimeQJS := instance.runtime
	lease := instance.lease
	instance.runtime = nil
	instance.mu.Unlock()
	if runtimeQJS == nil || !runtimeQJS.close() {
		if lease != nil {
			lease.markWorkerBroken()
		}
	}
}

func (instance *sentinelQJSInstance) call(ctx context.Context, method string, payload any) (string, error) {
	if instance == nil {
		return "", errors.New("Sentinel SDK instance is unavailable")
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("encode Sentinel SDK call: %w", err)
	}
	instance.mu.Lock()
	defer instance.mu.Unlock()
	if instance.closed || instance.runtime == nil {
		return "", errors.New("Sentinel SDK instance is closed")
	}
	if ctx == nil {
		ctx = instance.ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := sentinelSDKTurnstileTimeout
	if method == "startObserver" || method == "snapshotObserver" {
		timeout = sentinelSDKObserverTimeout
	}
	callCtx, cancelCall := context.WithTimeout(ctx, timeout)
	defer cancelCall()
	if instance.ctx != nil {
		stopLifetimeCancellation := context.AfterFunc(instance.ctx, cancelCall)
		defer stopLifetimeCancellation()
		if err = instance.ctx.Err(); err != nil {
			return "", err
		}
	}
	script := "globalThis.__sentinelBridge[" + strconv.Quote(method) + "](JSON.parse(" + strconv.Quote(string(data)) + "))"
	result := ""
	err = instance.runtime.run(callCtx, func(runtimeQJS *qjs.Runtime) error {
		value, errEval := runtimeQJS.Eval("sentinel-call.js", qjs.Code(script), qjs.FlagAsync())
		if errEval != nil {
			return errEval
		}
		if value.IsPromise() {
			awaited, awaitErr := value.Await()
			if awaitErr != nil {
				return awaitErr
			}
			result = awaited.String()
			if awaited.Raw() == value.Raw() {
				if !safeFreeSentinelQJSValue(awaited) {
					return errors.New("release Sentinel SDK async result")
				}
				return nil
			}
			if !safeFreeSentinelQJSValue(awaited) {
				return errors.New("release Sentinel SDK awaited result")
			}
			// QuickJS js_std_await calls JS_FreeValue on fulfilled or rejected
			// promises. The Go wrapper retains a stale handle, so freeing value here
			// would double-free it; only the returned result remains owned by Go.
			return nil
		}
		result = value.String()
		if !safeFreeSentinelQJSValue(value) {
			return errors.New("release Sentinel SDK result")
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return result, nil
}

func evalSentinelQJS(runtimeQJS *qjs.Runtime, filename, source string) error {
	value, err := runtimeQJS.Eval(filename, qjs.Code(source))
	if err != nil {
		return err
	}
	if !safeFreeSentinelQJSValue(value) {
		return errors.New("release Sentinel SDK bootstrap value")
	}
	return nil
}

func safeFreeSentinelQJSValue(value *qjs.Value) (ok bool) {
	if value == nil {
		return true
	}
	ok = true
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	value.Free()
	return ok
}
