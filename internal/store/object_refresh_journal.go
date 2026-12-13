package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type objectRefreshJournal struct {
	store  *ObjectTokenStore
	owners sync.Map
}

func (s *ObjectTokenStore) RefreshJournalFor(*cliproxyauth.Auth) (codex.RefreshJournal, error) {
	if s == nil || s.client == nil {
		return nil, &codex.RefreshPreSendError{Stage: "claim"}
	}
	return &objectRefreshJournal{store: s}, nil
}

func (j *objectRefreshJournal) RefreshJournalScope() any { return j.store }

func (j *objectRefreshJournal) RefreshClaim(ctx context.Context, key string) (bool, error) {
	if !codex.ValidRefreshKey(key) {
		return false, &codex.RefreshPreSendError{Stage: "claim"}
	}
	if exists, errCheck := j.exists(ctx, key+"/receipt"); errCheck != nil {
		return false, &codex.RefreshPreSendError{Stage: "claim"}
	} else if exists {
		return false, nil
	}

	// A stable, non-secret sentinel avoids a growing collection of probe
	// objects. Recheck before each new claim in case the backend changed.
	for attempt := 0; attempt < 2; attempt++ {
		created, _, errProbe := j.create(ctx, "conditional-create-probe", []byte("probe"))
		if errProbe != nil || (created && attempt == 1) {
			return false, &codex.RefreshPreSendError{Stage: "claim-probe"}
		}
		if !created {
			break
		}
	}
	created, etag, errCreate := j.create(ctx, key+"/claim", []byte(rand.Text()))
	if errCreate == nil && created {
		j.owners.Store(key, etag)
	}
	return created, errCreate
}

func (j *objectRefreshJournal) RefreshRead(ctx context.Context, key string) ([]byte, error) {
	if !codex.ValidRefreshKey(key) {
		return nil, errors.New("invalid refresh key")
	}
	resp, errGet := j.request(ctx, http.MethodGet, key+"/receipt", nil, nil)
	if errGet != nil {
		return nil, errGet
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		_ = resp.Body.Close()
		exists, errCheck := j.exists(ctx, key+"/claim")
		if errCheck != nil {
			return nil, errCheck
		}
		if exists {
			return []byte(codex.PendingRefreshReceipt), nil
		}
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New("object refresh read failed")
	}
	data, errRead := io.ReadAll(io.LimitReader(resp.Body, codex.MaxRefreshReceiptBytes+1))
	if errRead != nil || len(data) == 0 || len(data) > codex.MaxRefreshReceiptBytes {
		return nil, errors.New("invalid object refresh receipt")
	}
	return data, nil
}

func (j *objectRefreshJournal) RefreshComplete(ctx context.Context, key string, receipt []byte) error {
	if _, owned := j.owners.LoadAndDelete(key); !owned || len(receipt) == 0 || len(receipt) > codex.MaxRefreshReceiptBytes {
		return errors.New("unowned refresh claim or invalid receipt")
	}
	created, _, errCreate := j.create(ctx, key+"/receipt", receipt)
	if errCreate != nil || !created {
		return errors.New("object refresh receipt not created")
	}
	return nil
}

func (j *objectRefreshJournal) RefreshRelease(ctx context.Context, key string) error {
	owner, owned := j.owners.LoadAndDelete(key)
	if !owned {
		return errors.New("unowned refresh claim")
	}
	if exists, errCheck := j.exists(ctx, key+"/receipt"); errCheck != nil || exists {
		return errors.New("cannot prove receipt absent")
	}
	headers := make(http.Header)
	if etag := owner.(string); etag != "" {
		headers.Set("If-Match", etag)
	}
	resp, errDelete := j.request(ctx, http.MethodDelete, key+"/claim", headers, nil)
	if errDelete != nil {
		return errDelete
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return errors.New("object refresh claim not released")
	}
	return nil
}

func (j *objectRefreshJournal) exists(ctx context.Context, suffix string) (bool, error) {
	resp, errHead := j.request(ctx, http.MethodHead, suffix, nil, nil)
	if errHead != nil {
		return false, errHead
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	default:
		return false, errors.New("object refresh check failed")
	}
}

func (j *objectRefreshJournal) create(ctx context.Context, suffix string, data []byte) (bool, string, error) {
	headers := http.Header{"If-None-Match": []string{"*"}}
	resp, errPut := j.request(ctx, http.MethodPut, suffix, headers, data)
	if errPut != nil {
		return false, "", errPut
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusPreconditionFailed:
		return false, "", nil
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
		return true, resp.Header.Get("ETag"), nil
	default:
		return false, "", errors.New("object refresh write failed")
	}
}

// Sign the literal wildcard. The bundled MinIO ETag helper quotes it, which
// is a different precondition. Never expose a signed URL to diagnostics.
func (j *objectRefreshJournal) request(ctx context.Context, method, suffix string, headers http.Header, data []byte) (*http.Response, error) {
	s := j.store
	key := s.prefixedKey("codex-refresh/" + suffix)
	signed, errSign := s.client.PresignHeader(ctx, method, s.cfg.Bucket, key, time.Minute, nil, headers)
	if errSign != nil {
		return nil, errors.New("object refresh signing failed")
	}
	req, errReq := http.NewRequestWithContext(ctx, method, signed.String(), bytes.NewReader(data))
	if errReq != nil {
		return nil, errors.New("object refresh request failed")
	}
	req.GetBody = nil
	if headers != nil {
		req.Header = headers
	}
	client := *s.conditionalHTTPClient()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if method == http.MethodDelete {
		// Never retry an uncertain DELETE against a successor's claim.
		base, ok := client.Transport.(*http.Transport)
		if !ok || base == nil {
			return nil, errors.New("invalid object refresh transport")
		}
		transport := base.Clone()
		transport.DisableKeepAlives = true
		transport.Protocols = new(http.Protocols)
		transport.Protocols.SetHTTP1(true)
		client.Transport = transport
		defer transport.CloseIdleConnections()
	}
	resp, errDo := client.Do(req)
	if errDo != nil {
		return nil, errors.New("object refresh transport failed")
	}
	return resp, nil
}
