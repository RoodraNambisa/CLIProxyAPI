package api

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	log "github.com/sirupsen/logrus"
)

// proxyTrust holds only the proxy peers installed into this listener. Never
// save a discovered gateway to YAML or change Gin's trust list while serving.
type proxyTrust struct {
	peers     []string
	automatic bool
}

func configureTrustedProxies(engine *gin.Engine, configured []string, discover func() string) proxyTrust {
	trust := proxyTrust{peers: slices.Clone(configured)}
	if configured == nil {
		if gateway := discover(); gateway != "" {
			trust = proxyTrust{peers: []string{gateway}, automatic: true}
			// Zeabur appends the client to X-Forwarded-For. Other client
			// identity headers are not part of this single-hop trust policy.
			engine.RemoteIPHeaders = []string{"X-Forwarded-For"}
		}
	}
	if err := engine.SetTrustedProxies(trust.peers); err != nil {
		_ = engine.SetTrustedProxies(nil)
		log.Warn("invalid trusted-proxies, ignoring forwarded client IPs")
		return proxyTrust{}
	}
	if trust.automatic {
		log.Info("using the Zeabur ingress gateway for client IP attribution")
	}
	return trust
}

func (p proxyTrust) changed(configured []string) bool {
	if p.automatic {
		return configured != nil
	}
	return !slices.Equal(configured, p.peers) || (configured == nil) != (p.peers == nil)
}

// Used on the management diagnostic endpoint only.
func (p proxyTrust) contains(peer string) bool {
	ip := net.ParseIP(peer)
	if ip == nil {
		return false
	}
	for _, rule := range p.peers {
		if blockIP := net.ParseIP(rule); blockIP != nil {
			if ip.Equal(blockIP) {
				return true
			}
		} else if _, block, err := net.ParseCIDR(rule); err == nil && block.Contains(ip) {
			return true
		}
	}
	return false
}

// Zeabur's host-network ingress reaches the pod via its own CNI gateway.
// A private address, Kubernetes, or a forwarding header alone is insufficient.
func inZeaburPod(getenv func(string) string) bool {
	switch strings.ToLower(strings.TrimSpace(getenv("ZEABUR"))) {
	case "", "0", "false", "off", "no":
		return false
	}
	for _, key := range []string{"ZEABUR_SERVICE_ID", "ZEABUR_ENVIRONMENT_ID", "ZEABUR_PROJECT_ID", "KUBERNETES_SERVICE_HOST"} {
		if strings.TrimSpace(getenv(key)) == "" {
			return false
		}
	}
	return true
}

func zeaburGateway() string {
	if !inZeaburPod(os.Getenv) {
		return ""
	}
	f, err := os.Open("/proc/net/route")
	if err != nil {
		return ""
	}
	defer func() { _ = f.Close() }()
	return podGateway(f)
}

// Only accept a single active, private IPv4 gateway on the pod's primary
// interface. Linux prints the address as a native-endian integer in hex.
func podGateway(r io.Reader) string {
	scanner := bufio.NewScanner(r)
	var gateway netip.Addr
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 || fields[1] != "00000000" {
			continue
		}
		if len(fields) < 8 {
			return ""
		}
		if fields[7] != "00000000" {
			continue
		}
		if fields[0] != "eth0" || len(fields[2]) != 8 || gateway.IsValid() {
			return ""
		}
		flags, err := strconv.ParseUint(fields[3], 16, 32)
		if err != nil || flags&3 != 3 || flags&0x200 != 0 {
			return ""
		}
		raw, err := strconv.ParseUint(fields[2], 16, 32)
		if err != nil {
			return ""
		}
		var addr [4]byte
		binary.NativeEndian.PutUint32(addr[:], uint32(raw))
		gateway = netip.AddrFrom4(addr)
	}
	if scanner.Err() != nil || !gateway.IsPrivate() {
		return ""
	}
	return gateway.String()
}
