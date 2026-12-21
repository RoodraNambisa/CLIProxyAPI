package management

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// StartChatGPTWebLoginTask starts a bounded background login task.
func (h *Handler) StartChatGPTWebLoginTask(c *gin.Context) {
	executor, manager, errExecutor := h.chatGPTWebManagementExecutor()
	if errExecutor != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": errExecutor.Error()})
		return
	}
	inputs, errInput := readChatGPTWebLoginTaskInput(c)
	if errInput != nil {
		status := http.StatusBadRequest
		var maxBytesError *http.MaxBytesError
		if errors.As(errInput, &maxBytesError) || errors.Is(errInput, errChatGPTWebLoginTaskInputTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		c.JSON(status, gin.H{"error": errInput.Error()})
		return
	}
	taskManager := h.chatGPTWebTaskManager()
	task, taskCtx, errCreate := taskManager.create(inputs)
	if errCreate != nil {
		status := http.StatusConflict
		switch {
		case errors.Is(errCreate, errChatGPTWebLoginTaskClosed):
			status = http.StatusServiceUnavailable
		case errors.Is(errCreate, errChatGPTWebLoginTaskCapacity):
			status = http.StatusTooManyRequests
		}
		c.JSON(status, gin.H{"error": errCreate.Error()})
		return
	}
	taskCtx = PopulateAuthContext(taskCtx, c)
	go func() {
		defer taskManager.taskDone()
		h.runChatGPTWebLoginTask(taskCtx, task.ID, inputs, executor, manager)
	}()
	c.JSON(http.StatusAccepted, task)
}

// GetChatGPTWebLoginTask returns one task snapshot.
func (h *Handler) GetChatGPTWebLoginTask(c *gin.Context) {
	taskManager := h.chatGPTWebTaskManager()
	if taskManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "chatgpt web login tasks are unavailable"})
		return
	}
	task, ok := taskManager.get(c.Param("id"))
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": "chatgpt web login task not found"})
		return
	}
	c.JSON(http.StatusOK, task)
}

// CancelChatGPTWebLoginTask cancels pending and in-flight login acquisitions.
func (h *Handler) CancelChatGPTWebLoginTask(c *gin.Context) {
	taskManager := h.chatGPTWebTaskManager()
	if taskManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "chatgpt web login tasks are unavailable"})
		return
	}
	task, ok := taskManager.cancelTask(c.Param("id"))
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": "chatgpt web login task not found"})
		return
	}
	c.JSON(http.StatusOK, task)
}

// ReloginChatGPTWebAuth performs a synchronous manual re-login for one file.
func (h *Handler) ReloginChatGPTWebAuth(c *gin.Context) {
	if strings.EqualFold(strings.TrimSpace(c.Query("async")), "true") ||
		strings.Contains(strings.ToLower(c.GetHeader("Prefer")), "respond-async") {
		h.StartChatGPTWebReloginOperation(c)
		return
	}
	name := strings.TrimSpace(c.Param("name"))
	if name == "" || isUnsafeAuthFileName(name) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "valid auth file name is required"})
		return
	}
	auth := h.credentialOperation().findManagedAuth(name)
	if auth == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "auth file not found"})
		return
	}
	if !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "auth file is not a chatgpt web credential"})
		return
	}
	executor, manager, errExecutor := h.chatGPTWebManagementExecutor()
	if errExecutor != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": errExecutor.Error()})
		return
	}
	email := authEmail(auth)
	if email == "" {
		email = auth.ID
	}
	owner := "manual:" + uuid.NewString()
	taskManager := h.chatGPTWebTaskManager()
	if errReserve := taskManager.reserveEmail(email, owner); errReserve != nil {
		c.JSON(http.StatusConflict, gin.H{"error": errReserve.Error()})
		return
	}
	defer taskManager.releaseEmail(email, owner)
	manualReloginConcurrency := config.DefaultChatGPTWebManualReloginConcurrency
	if cfg := h.currentConfig(); cfg != nil {
		manualReloginConcurrency = cfg.ChatGPTWeb.ResolvedManualReloginConcurrency()
	}
	operationCtx, releaseOperation, errOperation := taskManager.beginManualOperation(c.Request.Context(), manualReloginConcurrency)
	if errOperation != nil {
		writeChatGPTWebManualReloginAdmissionError(c, errOperation)
		return
	}
	defer releaseOperation()
	status, response := h.executeChatGPTWebManualRelogin(operationCtx, auth, executor, manager)
	c.JSON(status, response)
}

func writeChatGPTWebManualReloginAdmissionError(c *gin.Context, errOperation error) {
	status := http.StatusServiceUnavailable
	response := gin.H{
		"status":         "failed",
		"error_category": "manual_relogin_unavailable",
		"error":          "chatgpt web re-login is unavailable",
		"failure_stage":  "relogin",
	}
	if errors.Is(errOperation, errChatGPTWebManualReloginCapacity) {
		status = http.StatusTooManyRequests
		response["error_category"] = "manual_relogin_capacity"
		response["error"] = "manual re-login capacity is full"
		response["retry_after"] = chatGPTWebManualReloginRetrySec
		c.Header("Retry-After", fmt.Sprintf("%d", chatGPTWebManualReloginRetrySec))
	}
	if errors.Is(errOperation, context.Canceled) || errors.Is(errOperation, context.DeadlineExceeded) {
		status = http.StatusRequestTimeout
		response["error_category"] = "relogin_canceled"
		response["error"] = "chatgpt web re-login was canceled"
	}
	c.JSON(status, response)
}

func (h *Handler) executeChatGPTWebManualRelogin(ctx context.Context, auth *coreauth.Auth, executor chatGPTWebManagementExecutor, manager *coreauth.Manager) (int, gin.H) {
	loginProxy, loginProxyResolved := chatGPTWebManagementLoginProxySnapshot(executor)
	if !loginProxyResolved || !loginProxy.Enabled {
		releaseProxyBinding := manager.HoldProxyBinding(auth.ID)
		defer releaseProxyBinding()
	}
	updated, current, errRelogin := executor.ReloginCurrent(ctx, auth)
	if updated == nil {
		updated, _ = manager.GetByID(auth.ID)
	}
	response := gin.H{"status": "ok"}
	if updated != nil {
		response["auth"] = h.buildAuthFileEntry(updated)
	}
	if errors.Is(errRelogin, chatgptwebauth.ErrCredentialSuperseded) {
		response["status"] = "conflict"
		response["error_category"] = "credential_changed"
		response["error"] = "credential changed while re-login was running"
		return http.StatusConflict, response
	}
	if errRelogin != nil {
		if status, handled := chatGPTWebManualReloginPersistenceResponse(auth, current, errRelogin, response); handled {
			return status, response
		}
		category, message, status, _ := classifyChatGPTWebManagementError(errRelogin)
		response["status"] = "failed"
		response["error_category"] = category
		response["error"] = message
		if upstreamStatus := chatGPTWebManagementUpstreamHTTPStatus(errRelogin); upstreamStatus != 0 {
			response["upstream_http_status"] = upstreamStatus
		}
		if failureStage, attempts := chatGPTWebManagementErrorDiagnostics(errRelogin); failureStage != "" || attempts > 0 {
			if failureStage != "" {
				response["failure_stage"] = failureStage
			}
			if attempts > 0 {
				response["attempts"] = attempts
			}
		}
		if !current && errors.Is(errRelogin, context.Canceled) {
			status = http.StatusRequestTimeout
		}
		return status, response
	}
	if !current {
		response["status"] = "conflict"
		response["error_category"] = "credential_changed"
		response["error"] = "credential changed while re-login was running"
		return http.StatusConflict, response
	}
	return http.StatusOK, response
}

func (h *Handler) chatGPTWebManagementExecutor() (chatGPTWebManagementExecutor, *coreauth.Manager, error) {
	registered, manager, errExecutor := h.registeredChatGPTWebExecutor()
	if errExecutor != nil {
		return nil, nil, errExecutor
	}
	executor, ok := registered.(chatGPTWebManagementExecutor)
	if !ok {
		return nil, nil, errors.New("chatgpt web management login is unavailable")
	}
	return executor, manager, nil
}

func (h *Handler) chatGPTWebImportExecutor() (chatGPTWebImportExecutor, *coreauth.Manager, error) {
	registered, manager, errExecutor := h.registeredChatGPTWebExecutor()
	if errExecutor != nil {
		return nil, nil, errExecutor
	}
	executor, ok := registered.(chatGPTWebImportExecutor)
	if !ok {
		return nil, nil, errors.New("chatgpt web credential import is unavailable")
	}
	return executor, manager, nil
}

func (h *Handler) chatGPTWebConversionExecutor() (chatGPTWebConversionExecutor, *coreauth.Manager, error) {
	registered, manager, errExecutor := h.registeredChatGPTWebExecutor()
	if errExecutor != nil {
		return nil, nil, errExecutor
	}
	executor, ok := registered.(chatGPTWebConversionExecutor)
	if !ok {
		return nil, nil, errors.New("chatgpt web credential conversion is unavailable")
	}
	return executor, manager, nil
}

func (h *Handler) registeredChatGPTWebExecutor() (coreauth.ProviderExecutor, *coreauth.Manager, error) {
	if h == nil {
		return nil, nil, errors.New("handler not initialized")
	}
	manager := h.coreAuthRuntimeManager()
	if manager == nil {
		return nil, nil, errors.New("core auth manager unavailable")
	}
	registered, ok := manager.Executor(chatgptwebauth.Provider)
	if !ok || registered == nil {
		return nil, nil, errors.New("chatgpt web executor unavailable")
	}
	return registered, manager, nil
}

func (h *Handler) runChatGPTWebLoginTask(ctx context.Context, taskID string, inputs []chatGPTWebLoginInput, executor chatGPTWebManagementExecutor, manager *coreauth.Manager) {
	taskManager := h.chatGPTWebTaskManager()
	if !taskManager.start(taskID) {
		taskManager.finish(taskID, true)
		return
	}
	jobs := make(chan int)
	var workers sync.WaitGroup
	workerCount := min(chatGPTWebLoginTaskWorkers, len(inputs))
	workers.Add(workerCount)
	for range workerCount {
		go func() {
			defer workers.Done()
			for index := range jobs {
				if !taskManager.acquireSlot(ctx) {
					taskManager.setResult(taskID, index, canceledChatGPTWebLoginTaskResult(inputs[index]))
					continue
				}
				if !taskManager.markRunning(taskID, index) {
					taskManager.releaseSlot()
					continue
				}
				if errContext := ctx.Err(); errContext != nil {
					taskManager.setResult(taskID, index, canceledChatGPTWebLoginTaskResult(inputs[index]))
					taskManager.releaseSlot()
					continue
				}
				result := h.executeChatGPTWebLogin(ctx, inputs[index], executor, manager, func() (context.Context, bool) {
					if !taskManager.beginCommit(taskID, index) {
						return nil, false
					}
					commitCtx := taskManager.lifecycleContext()
					if requestInfo := coreauth.GetRequestInfo(ctx); requestInfo != nil {
						commitCtx = coreauth.WithRequestInfo(commitCtx, requestInfo)
					}
					return commitCtx, true
				})
				taskManager.setResult(taskID, index, result)
				taskManager.releaseSlot()
			}
		}()
	}

sendLoop:
	for index := range inputs {
		select {
		case jobs <- index:
		case <-ctx.Done():
			break sendLoop
		}
	}
	close(jobs)
	workers.Wait()
	for index := range inputs {
		inputs[index].Password = ""
		inputs[index].TOTPSecret = ""
	}
	taskManager.finish(taskID, ctx.Err() != nil)
}

func (h *Handler) executeChatGPTWebLogin(ctx context.Context, input chatGPTWebLoginInput, executor chatGPTWebManagementExecutor, manager *coreauth.Manager, beginCommit func() (context.Context, bool)) chatGPTWebLoginTaskResult {
	result := chatGPTWebLoginTaskResult{
		Line:   input.Line,
		Email:  input.Email,
		Status: chatGPTWebLoginResultFailed,
	}
	operationCtx, releaseOperation, errOperation := executor.BeginLoginOperation(ctx, input.Email)
	if errOperation != nil {
		result.ErrorCategory, result.Error, result.HTTPStatus, result.LifecycleState = classifyChatGPTWebManagementError(errOperation)
		if result.ErrorCategory == "canceled" {
			result.Status = chatGPTWebLoginResultCanceled
		}
		return result
	}
	defer releaseOperation()
	ctx = operationCtx

	fileName := input.TargetName
	if fileName == "" {
		fileName = chatGPTWebCredentialFileName(input.Email)
	}
	var (
		existing    *coreauth.Auth
		errExisting error
	)
	if input.TargetName != "" {
		existing, errExisting = findNamedChatGPTWebAuth(ctx, manager, fileName, input.Email)
	} else {
		existing, errExisting = findExistingChatGPTWebAuth(ctx, manager, fileName, input.Email)
	}
	if errExisting != nil {
		if errors.Is(errExisting, errChatGPTWebCredentialIDOwned) {
			result.ErrorCategory = "credential_id_conflict"
			result.Error = "credential name is already used by another account"
			result.HTTPStatus = http.StatusConflict
		} else if errors.Is(errExisting, errChatGPTWebCredentialMultiple) {
			result.ErrorCategory = "credential_ambiguous"
			result.Error = "multiple chatgpt web credentials use this email"
			result.HTTPStatus = http.StatusConflict
		} else {
			result.ErrorCategory, result.Error, result.HTTPStatus, result.LifecycleState = classifyChatGPTWebManagementError(errExisting)
			if result.ErrorCategory == "canceled" {
				result.Status = chatGPTWebLoginResultCanceled
			}
		}
		return result
	}
	pending := existing
	var existingCredential *chatgptwebauth.Credential
	if pending == nil {
		pending = &coreauth.Auth{
			ID:       fileName,
			Provider: chatgptwebauth.Provider,
			FileName: fileName,
			Label:    input.Email,
			Metadata: map[string]any{"type": chatgptwebauth.Provider, "email": input.Email},
		}
	} else {
		existingCredential, _ = chatgptwebauth.ParseCredential(pending.Metadata)
	}
	loginProxy, loginProxyResolved := chatGPTWebManagementLoginProxySnapshot(executor)
	loginProxyEnabled := loginProxyResolved && loginProxy.Enabled
	resolved := pending
	if !loginProxyEnabled {
		releaseProxyBinding := manager.HoldProxyBinding(pending.ID)
		defer releaseProxyBinding()
		var errResolve error
		resolved, errResolve = manager.ResolveProxyAuth(ctx, pending)
		if errResolve != nil {
			result.ErrorCategory, result.Error, result.HTTPStatus, result.LifecycleState = classifyChatGPTWebManagementError(errResolve)
			if result.ErrorCategory == "canceled" {
				result.Status = chatGPTWebLoginResultCanceled
			}
			return result
		}
	}
	credential, errLogin := executor.Login(ctx, chatgptwebauth.LoginInput{
		Email:              input.Email,
		Password:           input.Password,
		TOTPSecret:         input.TOTPSecret,
		ProxyURL:           resolved.EffectiveProxyURL(),
		LoginProxy:         loginProxy,
		LoginProxyResolved: loginProxyResolved,
		Credential:         existingCredential,
	})
	if errors.Is(ctx.Err(), context.Canceled) {
		return canceledChatGPTWebLoginTaskResult(input)
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(errLogin, context.DeadlineExceeded) {
		errLogin = errors.Join(errLogin, context.DeadlineExceeded)
	}
	if errLogin != nil && !loginProxyEnabled && resolved.EffectiveProxyBindingID() != "" {
		errLogin = manager.ReportProxyFailure(ctx, resolved, errLogin)
	}

	var installed *coreauth.Auth
	if shouldPersistChatGPTWebLoginCredential(credential, errLogin) {
		if beginCommit == nil {
			result.ErrorCategory = "persist_failed"
			result.Error = "credential persistence is unavailable"
			result.HTTPStatus = http.StatusInternalServerError
			return result
		}
		persistCtx, allowed := beginCommit()
		if !allowed {
			return canceledChatGPTWebLoginTaskResult(input)
		}
		var errPersist error
		installed, errPersist = h.persistChatGPTWebLoginCredential(persistCtx, manager, fileName, credential, existing, errLogin)
		if errPersist != nil {
			outcome, explicit := coreauth.SaveOutcomeFromError(errPersist)
			// A committed post-auth hook does not imply that manager registration completed.
			if (explicit && (outcome == coreauth.SaveOutcomeUncertain || outcome == coreauth.SaveOutcomeCommitted)) ||
				(!explicit && (errors.Is(errPersist, context.Canceled) || errors.Is(errPersist, context.DeadlineExceeded))) {
				result.ErrorCategory = "persist_uncertain"
				result.Error = "credential persistence outcome is uncertain"
				result.HTTPStatus = http.StatusServiceUnavailable
				result.LifecycleState = string(chatgptwebauth.SafeLifecycleState(string(credential.LifecycleState)))
				return result
			}
			if errors.Is(errPersist, context.Canceled) || errors.Is(errPersist, context.DeadlineExceeded) {
				canceled := canceledChatGPTWebLoginTaskResult(input)
				canceled.LifecycleState = string(chatgptwebauth.SafeLifecycleState(string(credential.LifecycleState)))
				return canceled
			}
			if errors.Is(errPersist, errChatGPTWebCredentialIdentityOwned) {
				result.ErrorCategory = "identity_conflict"
				result.Error = "credential identity is already used by another account file"
				result.HTTPStatus = http.StatusConflict
			} else if errors.Is(errPersist, errChatGPTWebCredentialLookup) {
				result.ErrorCategory = "credential_lookup_failed"
				result.Error = "unable to inspect existing credentials"
				result.HTTPStatus = http.StatusServiceUnavailable
			} else if errors.Is(errPersist, coreauth.ErrChatGPTWebEmailAlreadyExists) {
				result.ErrorCategory = "credential_ambiguous"
				result.Error = "multiple chatgpt web credentials use this email"
				result.HTTPStatus = http.StatusConflict
			} else if errors.Is(errPersist, coreauth.ErrAuthAlreadyExists) || errors.Is(errPersist, errChatGPTWebCredentialChanged) {
				result.ErrorCategory = "credential_changed"
				result.Error = "credential changed while login was running"
				result.HTTPStatus = http.StatusConflict
			} else {
				result.ErrorCategory = "persist_failed"
				result.Error = "failed to save chatgpt web credential"
				result.HTTPStatus = http.StatusInternalServerError
			}
			if credential != nil {
				result.LifecycleState = string(chatgptwebauth.SafeLifecycleState(string(credential.LifecycleState)))
			}
			return result
		}
		result.Name = installed.FileName
		result.AuthIndex = installed.EnsureIndex()
		result.LifecycleState = installed.LifecycleState()
	}
	if errLogin != nil {
		result.ErrorCategory, result.Error, result.HTTPStatus, result.LifecycleState = classifyChatGPTWebManagementError(errLogin)
		result.FailureStage, result.Attempts = chatGPTWebManagementErrorDiagnostics(errLogin)
		result.UpstreamHTTPStatus = chatGPTWebManagementUpstreamHTTPStatus(errLogin)
		if result.ErrorCategory == "canceled" {
			result.Status = chatGPTWebLoginResultCanceled
		}
		if installed != nil {
			result.LifecycleState = installed.LifecycleState()
		}
		return result
	}
	if credential == nil || installed == nil {
		result.ErrorCategory = "login_failed"
		result.Error = "chatgpt web login returned no credential"
		result.HTTPStatus = http.StatusBadGateway
		return result
	}
	result.Status = chatGPTWebLoginResultSuccess
	result.ErrorCategory = ""
	result.Error = ""
	result.HTTPStatus = 0
	return result
}
