package management

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

const libraryCleanupMaxTargets = coreauth.LibraryCleanupMaxTargets

func (h *Handler) GetChatGPTWebLibraryCleanup(c *gin.Context) {
	page, err := strconv.Atoi(c.DefaultQuery("page", "1"))
	if err != nil || page < 1 || page > libraryCleanupMaxTargets {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid progress page"})
		return
	}
	c.Header("Cache-Control", "no-store")
	if h == nil || h.tasks.disabled || h.lifetime.stopping() {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "library cleanup is unavailable"})
		return
	}
	view := h.credentialView()
	if view.manager == nil {
		c.JSON(http.StatusOK, gin.H{"task": nil})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"task":                          view.manager.LibraryCleanup().PublicSnapshot(page),
		"supports_credential_revisions": true,
		"selection_revision":            librarySelectionRevision(view.binding.scopeID, view.manager.LibraryCleanupRevision()),
	})
}

func (h *Handler) CancelChatGPTWebLibraryCleanup(c *gin.Context) {
	var task *coreauth.LibraryCleanupTask
	if manager := h.coreAuthRuntimeManager(); manager != nil && !h.tasks.disabled && !h.lifetime.stopping() {
		task, _ = manager.LibraryCleanup().Cancel(c.Param("id"))
	}
	if task == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "library cleanup task not found"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"task": task})
}

// An explicit "all" confirmation protects membership without sending every
// name. Named selections use each listed credential's own edit revision.
func librarySelectionRevision(scope string, revision uint64) string {
	return scope + "." + strconv.FormatUint(revision, 10)
}

type libraryCleanupRequest struct {
	Revisions         credentialRevisions `json:"credential_revisions,omitzero"`
	SelectionRevision credentialRevision  `json:"selection_revision,omitzero"`
	Names             []string            `json:"names"`
	All               bool                `json:"all"`
	Confirm           bool                `json:"confirm_delete_all_files"`
	Concurrency       int                 `json:"concurrency"`
}

func (r libraryCleanupRequest) valid() bool {
	if !r.Confirm || r.Concurrency < 1 || r.Concurrency > 32 {
		return false
	}
	if r.All {
		return len(r.Names) == 0 && r.Revisions == nil
	}
	return r.SelectionRevision == "" && len(r.Names) > 0 && len(r.Names) <= libraryCleanupMaxTargets && r.Revisions.covers(r.Names)
}

// Resolve every name using the same directory. A nil ID list is reserved
// for an explicit "all" selection, never a failed or empty name lookup.
func (r libraryCleanupRequest) targets(ctx context.Context, op credentialTaskOperation) ([]coreauth.LibraryCleanupTarget, error) {
	var ids []string
	if !r.All {
		ids = make([]string, 0, len(r.Names))
	}
	names := make(map[string]string, len(r.Names))
	for _, name := range r.Names {
		if ctx.Err() != nil || op.lifetime.Err() != nil {
			return nil, errCredentialOwnerChanged
		}
		auth := op.findManagedAuth(name)
		isWeb := auth != nil && strings.EqualFold(auth.Provider, chatgptwebauth.Provider)
		if r.Revisions != nil && (!isWeb || !matchesEditTarget(auth, r.Revisions[name], "")) {
			return nil, errEditConflict
		}
		if !isWeb {
			return nil, errors.New("selection contains a missing or non-ChatGPT Web credential")
		}
		if _, duplicate := names[auth.ID]; duplicate && r.Revisions != nil {
			return nil, errors.New("each conditional library target must be unique")
		}
		ids = append(ids, auth.ID)
		names[auth.ID] = name
	}
	selected := op.owner.manager.SnapshotMaintenanceTargets(chatgptwebauth.Provider, ids)
	if len(selected) == 0 || len(selected) > libraryCleanupMaxTargets {
		return nil, errors.New("choose between 1 and 50000 ChatGPT Web credentials")
	}
	targets := make([]coreauth.LibraryCleanupTarget, 0, len(selected))
	for _, item := range selected {
		if name := names[item.ID]; name != "" {
			item.Name = name
		}
		targets = append(targets, coreauth.LibraryCleanupTarget{Name: item.Name, AuthID: item.ID, InstanceID: item.InstanceID})
	}
	return targets, nil
}

func (h *Handler) StartChatGPTWebLibraryCleanup(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	if h == nil || h.lifetime.stopping() || h.tasks.disabled {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "library cleanup is unavailable"})
		return
	}
	op := h.credentialTaskOperation()
	manager := op.owner.manager
	if manager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "auth manager is unavailable"})
		return
	}
	revision := manager.LibraryCleanupRevision()
	var request libraryCleanupRequest
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4<<20)
	if err := decodeStrictJSONBody(c, &request); err != nil {
		c.JSON(chatGPTWebAccountInfoRequestErrorStatus(err), gin.H{"error": "invalid library cleanup request"})
		return
	}
	if !request.valid() {
		c.JSON(http.StatusBadRequest, gin.H{"error": "confirm deletion, choose names or all with matching revisions, and set concurrency to an integer from 1 to 32"})
		return
	}
	ctx := c.Request.Context()
	if ctx.Err() != nil || !op.currentTaskTarget() ||
		(request.SelectionRevision != "" && string(request.SelectionRevision) != librarySelectionRevision(op.scopeID, revision)) {
		writeCredentialAdmissionError(c, errCredentialOwnerChanged)
		return
	}
	targets, err := request.targets(ctx, op)
	if ctx.Err() != nil || !op.currentTaskTarget() || revision != manager.LibraryCleanupRevision() || credentialSelectionChanged(err) {
		writeCredentialAdmissionError(c, errCredentialOwnerChanged)
		return
	}
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	task, err := op.startLibraryCleanup(&h.lifetime, targets, request.Concurrency)
	if err != nil {
		if credentialOwnerChanged(err) || errors.Is(err, context.Canceled) || !op.currentTaskTarget() || revision != manager.LibraryCleanupRevision() {
			writeCredentialAdmissionError(c, errCredentialOwnerChanged)
			return
		}
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"task": task})
}

// The manager owns the shared admission gate. Only the submitting
// handler waits for this job. Closing an observer has no side effects.
func (op credentialTaskOperation) startLibraryCleanup(l *managementLifetime, targets []coreauth.LibraryCleanupTarget, concurrency int) (*coreauth.LibraryCleanupTask, error) {
	if _, ok := l.begin(); !ok {
		return nil, errCredentialOwnerChanged
	}
	manager := op.owner.manager
	task, done, err := manager.LibraryCleanup().StartForBinding(op.writeContext(op.lifetime), targets, concurrency, manager)
	if err != nil {
		l.workers.Done()
		return nil, err
	}
	go func() { defer l.workers.Done(); <-done }()
	return task, nil
}
