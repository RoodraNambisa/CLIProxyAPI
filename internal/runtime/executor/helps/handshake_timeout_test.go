package helps

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"testing"
	"time"

	utls "github.com/refraction-networking/utls"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

type slowProxyDialer struct{ directContextDialer }

func (slowProxyDialer) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(60 * time.Millisecond):
	}
	local, remote := net.Pipe()
	go func() { _, _ = io.Copy(io.Discard, remote); _ = remote.Close() }()
	return local, nil
}

func TestTLSHandshakeTimeoutAfterDial(t *testing.T) {
	for _, native := range []bool{false, true} {
		outer, cancel := context.WithTimeout(t.Context(), time.Second)
		ctx := WithTLSHandshakeTimeout(outer, 30*time.Millisecond)
		start := time.Now()
		var err error
		if native {
			_, err = dialCodexNativeTLSWithDialer(ctx, slowProxyDialer{}, "tcp", "fixture:443", "fixture")
		} else {
			_, err = dialChromeUTLSWithDialer(ctx, slowProxyDialer{}, "tcp", "fixture:443", "fixture", chromeHelloID(""))
		}
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) < 80*time.Millisecond || outer.Err() != nil {
			t.Errorf("native %v failed after %v: %v", native, time.Since(start), err)
		}
		cancel()
	}
	cfg := &config.Config{TLSHandshakeTimeoutSeconds: 7}
	for _, c := range []*fallbackRoundTripper{
		NewUtlsHTTPClient(cfg, nil, 0).Transport.(*fallbackRoundTripper),
		NewChromeUtlsHTTPClient(t.Context(), cfg, nil, 0, "").Transport.(*fallbackRoundTripper),
		NewChromeUtlsHTTP1Client(t.Context(), cfg, nil, 0, "").Transport.(*fallbackRoundTripper),
		NewCodexNativeTLSHTTP1Client(t.Context(), cfg, nil, 0).Transport.(*fallbackRoundTripper),
	} {
		if c.handshakeTimeout != 7*time.Second {
			t.Fatal("missing handshake timeout")
		}
	}
}

func TestTLSHandshakeTimeoutDoesNotLimitStream(t *testing.T) {
	fixture := httptest.NewTLSServer(nil)
	defer fixture.Close()
	roots := x509.NewCertPool()
	roots.AddCert(fixture.Certificate())
	a, b := net.Pipe()
	defer func() { _ = a.Close(); _ = b.Close() }()
	server := tls.Server(b, fixture.TLS)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = a.Close() })
	defer stop()
	go func() {
		if err := server.HandshakeContext(ctx); err != nil {
			return
		}
		time.Sleep(220 * time.Millisecond)
		_, _ = server.Write([]byte("ok"))
	}()
	client := utls.UClient(a, &utls.Config{RootCAs: roots, ServerName: "example.com"}, utls.HelloGolang)
	if err := completeTLSHandshake(WithTLSHandshakeTimeout(ctx, 150*time.Millisecond), client); err != nil {
		t.Fatal(err)
	}
	var body [2]byte
	if _, err := io.ReadFull(client, body[:]); err != nil || string(body[:]) != "ok" {
		t.Fatalf("stream after handshake: %v", err)
	}
}
