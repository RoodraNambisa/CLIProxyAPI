package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
)

// Read the ETag and body from one GET. A separate HEAD can describe a
// different generation, including a different set of trailing documents.
func (s *ObjectTokenStore) readConfigVersion(ctx context.Context) (*remoteConfigVersion, error) {
	core := minio.Core{Client: s.client}
	body, _, headers, err := core.GetObject(ctx, s.cfg.Bucket, s.prefixedKey(objectStoreConfigKey), minio.GetObjectOptions{})
	if err != nil {
		if isExplicitObjectNotFound(err) && minio.ToErrorResponse(err).Code != "NoSuchBucket" {
			return nil, nil
		}
		return nil, errors.Join(errors.New("cannot fetch configuration object"), ctx.Err())
	}
	data, errRead := io.ReadAll(body)
	if errClose := body.Close(); errRead != nil || errClose != nil {
		return nil, errors.Join(errors.New("incomplete configuration object"), ctx.Err())
	}
	etag, err := configObjectETag(headers.Get("ETag"))
	if err != nil {
		return nil, err
	}
	return &remoteConfigVersion{data: data, etag: etag}, nil
}

func configObjectETag(value string) (string, error) {
	value = strings.TrimSpace(value)
	if len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' {
		value = value[1 : len(value)-1]
	}
	if value == "" || value == "*" || strings.HasPrefix(value, "W/") || strings.ContainsAny(value, "\" \t\r\n") {
		return "", errors.New("configuration object requires a strong ETag")
	}
	return `"` + value + `"`, nil
}

// A conditional, single-request PUT prevents an obsolete local mirror from
// replacing a later remote generation. Do not log URLs or service error bodies.
func (s *ObjectTokenStore) writeConfigVersion(ctx context.Context, previous *remoteConfigVersion, data []byte) (*remoteConfigVersion, error) {
	headers := make(http.Header)
	if previous == nil {
		headers.Set("If-None-Match", "*")
	} else {
		tag, err := configObjectETag(previous.etag)
		if err != nil {
			return nil, errors.Join(errConfigUploadRejected, err)
		}
		headers.Set("If-Match", tag)
	}
	headers.Set("Content-Type", "application/x-yaml")
	url, err := s.client.PresignHeader(ctx, http.MethodPut, s.cfg.Bucket, s.prefixedKey(objectStoreConfigKey), time.Minute, nil, headers)
	if err != nil {
		return nil, errors.Join(errConfigUploadRejected, errors.New("cannot sign configuration upload"), ctx.Err())
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, url.String(), bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("%w: cannot prepare configuration upload", errConfigUploadRejected)
	}
	request.Header = headers
	client := *s.conditionalHTTPClient()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := client.Do(request)
	if err != nil {
		return nil, errors.Join(errors.New("configuration upload outcome unknown"), ctx.Err())
	}
	_, errDrain := io.Copy(io.Discard, io.LimitReader(response.Body, 1<<20))
	errClose := response.Body.Close()
	switch response.StatusCode {
	case http.StatusConflict, http.StatusPreconditionFailed:
		return nil, errRemoteConfigChanged
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound,
		http.StatusMethodNotAllowed, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		return nil, fmt.Errorf("%w: HTTP %d", errConfigUploadRejected, response.StatusCode)
	default:
		return nil, fmt.Errorf("conditional configuration upload returned HTTP %d", response.StatusCode)
	}
	if errDrain != nil || errClose != nil {
		return nil, errors.Join(errors.New("incomplete configuration upload response"), ctx.Err())
	}
	etag, err := configObjectETag(response.Header.Get("ETag"))
	if err != nil {
		return nil, err
	}
	return &remoteConfigVersion{data: data, etag: etag}, nil
}
