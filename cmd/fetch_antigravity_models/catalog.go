package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sort"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	"github.com/tidwall/gjson"
)

func fetchModels(ctx context.Context, auth *coreauth.Auth, sources []string) ([]modelEntry, error) {
	token, _ := auth.Metadata["access_token"].(string)
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("selected credential has no access token")
	}
	project, _ := auth.Metadata["project_id"].(string)
	body, err := json.Marshal(struct {
		Project string `json:"project,omitempty"`
	}{strings.TrimSpace(project)})
	if err != nil {
		return nil, err
	}
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	tr, _, err := proxyutil.BuildHTTPTransport(auth.ProxyURL)
	if err != nil {
		return nil, errors.New("invalid credential proxy")
	}
	if tr != nil {
		client.Transport = tr
		defer tr.CloseIdleConnections()
	}
	last := errors.New("no catalog source")
	for _, base := range sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		models, err := requestModels(ctx, &client, base+antigravityModelsPath, token, body)
		if err == nil {
			return models, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		last = err
	}
	return nil, last
}

func requestModels(ctx context.Context, client *http.Client, target, token string, payload []byte) ([]modelEntry, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(payload))
	if err != nil {
		return nil, errors.New("invalid model source")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("User-Agent", misc.AntigravityUserAgent())
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("model source unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, errors.New("model source rejected the request")
	}
	const maxCatalog = 16 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxCatalog+1))
	if err != nil || len(raw) > maxCatalog {
		return nil, errors.New("incomplete or oversized model response")
	}
	return decodeModels(raw)
}

func decodeModels(raw []byte) ([]modelEntry, error) {
	if !gjson.ValidBytes(raw) {
		return nil, errors.New("invalid catalog JSON")
	}
	result := gjson.GetBytes(raw, "models")
	if !result.IsObject() {
		return nil, errors.New("missing model catalog")
	}
	entries := result.Map()
	models := make([]modelEntry, 0, len(entries))
	for originalName, modelData := range entries {
		modelID := strings.TrimSpace(originalName)
		switch modelID {
		case "", "chat_20706", "chat_23310", "tab_flash_lite_preview", "tab_jump_flash_lite_preview", "gemini-2.5-flash-thinking", "gemini-2.5-pro":
			continue
		}
		if !modelData.IsObject() {
			return nil, errors.New("invalid model entry")
		}
		display := modelData.Get("displayName").String()
		if display == "" {
			display = modelID
		}
		entry := modelEntry{ID: modelID, Name: modelID, Object: "model", OwnedBy: "antigravity", Type: "antigravity", DisplayName: display, Description: display}
		if maxTok := modelData.Get("maxTokens").Int(); maxTok > 0 {
			entry.ContextLength = int(maxTok)
		}
		if maxOut := modelData.Get("maxOutputTokens").Int(); maxOut > 0 {
			entry.MaxCompletionTokens = int(maxOut)
		}
		models = append(models, entry)
	}
	if len(models) == 0 {
		return nil, errors.New("no usable models returned")
	}
	sort.Slice(models, func(i, j int) bool { return models[i].ID < models[j].ID })
	for i := 1; i < len(models); i++ {
		if models[i-1].ID == models[i].ID {
			return nil, errors.New("ambiguous model IDs")
		}
	}
	return models, nil
}
