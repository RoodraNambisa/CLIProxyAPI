package clienterror

import (
	"errors"
	"fmt"
	"net/http"
	"testing"
)

type responseError struct {
	status int
	body   string
}

func (e responseError) Error() string        { return http.StatusText(e.status) }
func (e responseError) StatusCode() int      { return e.status }
func (e responseError) ResponseBody() []byte { return []byte(e.body) }

func TestMethodAndCloudflareRequestFault(t *testing.T) {
	for _, tc := range []struct {
		status int
		err    error
		want   bool
	}{
		{405, nil, true},
		{0, responseError{405, "Method Not Allowed"}, true},
		{403, errors.New("  Error Code: 1010\r\n"), true},
		{403, errors.New("responses stream terminated after 5ms: error code: 1010"), true},
		{0, fmt.Errorf("transport: %w", responseError{403, "error code: 1010"}), true},
		{403, nil, false},
		{403, errors.New("error code: 10100"), false},
		{403, errors.New("forbidden: error code: 1010"), false},
		{403, errors.New("responses stream terminated after unrelated text: error code: 1010"), false},
		{403, errors.New(`{"error":{"message":"error code: 1010"}}`), false},
		{403, responseError{403, `"error code: 1010"`}, false},
		{403, errors.New("error code: 1010 followed by text"), false},
		{502, responseError{403, "error code: 1010"}, false},
		{0, errors.New("error code: 1010"), false},
	} {
		if got := IsRequestFault(tc.status, tc.err); got != tc.want {
			t.Errorf("IsRequestFault(%d, %#v) = %v, want %v", tc.status, tc.err, got, tc.want)
		}
	}
}
