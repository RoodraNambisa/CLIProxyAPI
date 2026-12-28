package antigravity

import (
	"net/http"
	"testing"
)

func TestTrackScopedToOfficialRequestsAndClient(t *testing.T) {
	metadata := map[string]any{"oauth_client": "unified", "account_track": "business"}
	const origin = "https://cloudcode-pa.googleapis.com/v1internal:loadCodeAssist"
	for _, tc := range []struct{ uri, host, want string }{
		{origin, "", "business"},
		{"https://daily-cloudcode-pa.googleapis.com/v1internal:streamGenerateContent?alt=sse", "", "business"},
		{"https://cloudcode-pa.googleapis.com/other", "", ""},
		{"https://cloudcode-pa.googleapis.com.example.invalid/v1internal:loadCodeAssist", "", ""},
		{"http://cloudcode-pa.googleapis.com/v1internal:loadCodeAssist", "", ""},
		{TokenEndpoint, "", ""},
		{origin, "unrelated.example.invalid", ""},
	} {
		base := &http.Client{Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get(accountTrackHeader) != tc.want || r.Header["x-aicode-account-track"] != nil {
				t.Error("account classification escaped request scope", tc.uri)
			}
			return jsonResponse(`{}`), nil
		})}
		client := ClientForAccount(base, metadata)
		req, _ := http.NewRequestWithContext(t.Context(), "GET", tc.uri, nil)
		if tc.host != "" {
			req.Host = tc.host
		}
		req.Header["x-aicode-account-track"] = []string{"caller"}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if client == base || len(req.Header["x-aicode-account-track"]) != 1 || ClientForAccount(base, nil) != base {
			t.Error("mutated original client or headers")
		}
	}
}

func TestAccountTrackRecheckedOnRedirect(t *testing.T) {
	calls := 0
	base := &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		resp := jsonResponse(`{}`)
		switch calls {
		case 1:
			if req.Header.Get(accountTrackHeader) != "consumer" {
				t.Error("missing account track")
			}
			resp.StatusCode = 302
			resp.Header.Set("Location", "https://other.example.invalid/v1internal:countTokens")
		case 2:
			if req.Header.Get(accountTrackHeader) != "" {
				t.Error("leaked track on redirect")
			}
		default:
			t.Error("unexpected request")
		}
		return resp, nil
	})}
	client := ClientForAccount(base, map[string]any{"unified": true})
	req, _ := http.NewRequestWithContext(t.Context(), "GET", APIEndpoint+"/v1internal:countTokens", nil)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if calls != 2 {
		t.Error("unexpected request count")
	}
}
