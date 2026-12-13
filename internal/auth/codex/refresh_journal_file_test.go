package codex

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestFileRefreshJournalPrivateImmutableReceipt(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "created", "nested", "auth")
	cfg := &config.Config{AuthDir: dir}
	client := NewCodexAuth(cfg)
	if _, errStat := os.Stat(dir); !errors.Is(errStat, os.ErrNotExist) {
		t.Fatal("construction touched the auth directory")
	}
	const grant = "secret-fixture-grant"
	key := refreshGrantKey(ClientID, grant)
	path := filepath.Join(dir, refreshDirectory, key)
	client.httpClient.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		if info, errStat := os.Stat(path); errStat != nil || !info.IsDir() {
			t.Fatal("claim missing at send")
		}
		if _, errStat := os.Stat(filepath.Join(path, "receipt")); !errors.Is(errStat, os.ErrNotExist) {
			t.Fatal("receipt existed before exchange")
		}
		return journalSuccess("secret-fixture-access", "secret-fixture-rotation"), nil
	})
	first, errRefresh := client.RefreshTokens(t.Context(), grant)
	if errRefresh != nil {
		t.Fatal(errRefresh)
	}
	for _, name := range []string{dir, filepath.Dir(path), path, filepath.Join(path, "receipt")} {
		info, errStat := os.Lstat(name)
		if errStat != nil {
			t.Fatal(errStat)
		}
		if runtime.GOOS != "windows" && (info.Mode().Perm()&0o077 != 0 || (info.Mode().IsRegular() && info.Mode().Perm() != 0o600)) {
			t.Fatalf("unsafe mode %v", info.Mode())
		}
	}
	raw, errRead := os.ReadFile(filepath.Join(path, "receipt"))
	if errRead != nil || bytes.Contains(raw, []byte("secret-fixture")) || !bytes.Contains(raw, []byte("sealed_v1")) {
		t.Fatal("receipt not sealed", errRead)
	}
	entries, errList := os.ReadDir(path)
	if errList != nil || len(entries) != 1 || entries[0].Name() != "receipt" {
		t.Fatal("left temporary files", errList)
	}
	peer := &FileRefreshJournal{Dir: dir}
	if peer.RefreshComplete(t.Context(), key, []byte("replace")) == nil || peer.RefreshRelease(t.Context(), key) == nil {
		t.Fatal("non-owner changed a receipt")
	}
	for _, unsafe := range []string{"", "../", "/" + strings.Repeat("a", 63), strings.Repeat("A", 64), strings.Repeat("f", 65)} {
		if claimed, errClaim := peer.RefreshClaim(t.Context(), unsafe); claimed || errClaim == nil {
			t.Fatal("unsafe journal key accepted")
		}
	}
	restart := journalTestClient(dir, func(*http.Request) (*http.Response, error) { t.Fatal("replayed completed grant"); return nil, nil })
	reused, errReuse := restart.RefreshTokens(t.Context(), grant)
	if errReuse != nil || *first != *reused {
		t.Fatal("changed receipt after restart", errReuse)
	}
}

func TestFileRefreshJournalConcurrentClaims(t *testing.T) {
	dir := t.TempDir()
	key := refreshGrantKey(ClientID, "same")
	const workers = 32
	winners := make(chan *FileRefreshJournal, workers)
	var group sync.WaitGroup
	for range workers {
		group.Go(func() {
			j := &FileRefreshJournal{Dir: dir}
			claimed, errClaim := j.RefreshClaim(t.Context(), key)
			if errClaim != nil {
				t.Error(errClaim)
			} else if claimed {
				winners <- j
			}
		})
	}
	group.Wait()
	if len(winners) != 1 {
		t.Fatalf("claims=%d", len(winners))
	}
	owner := <-winners
	other := &FileRefreshJournal{Dir: dir}
	if data, errRead := other.RefreshRead(t.Context(), key); errRead != nil || string(data) != PendingRefreshReceipt {
		t.Fatalf("pending claim lost: %v", errRead)
	}
	if other.RefreshRelease(t.Context(), key) == nil {
		t.Fatal("peer released claim")
	}
	if errRelease := owner.RefreshRelease(t.Context(), key); errRelease != nil {
		t.Fatal(errRelease)
	}
	if ok, errClaim := other.RefreshClaim(t.Context(), key); errClaim != nil || !ok {
		t.Fatal("retry after release", errClaim)
	}
	if owner.RefreshRelease(t.Context(), key) == nil {
		t.Fatal("stale owner erased successor")
	}
	if errComplete := other.RefreshComplete(t.Context(), key, []byte(PendingRefreshReceipt)); errComplete != nil {
		t.Fatal(errComplete)
	}
	if other.RefreshRelease(t.Context(), key) == nil {
		t.Fatal("completed claim released")
	}
}

func TestFileRefreshJournalUnsafePathsFailClosed(t *testing.T) {
	key := refreshGrantKey(ClientID, "unsafe")
	for _, tc := range []string{"journal-link", "claim-link", "receipt-link", "loose-directory", "loose-file", "directory-as-file", "truncated", "substituted-claim"} {
		t.Run(tc, func(t *testing.T) {
			dir := t.TempDir()
			outside := t.TempDir()
			root := filepath.Join(dir, refreshDirectory)
			claim := filepath.Join(root, key)
			receipt := filepath.Join(claim, "receipt")
			if errMkdir := os.MkdirAll(claim, 0o700); errMkdir != nil {
				t.Fatal(errMkdir)
			}
			link := func(name string) {
				if errRemove := os.RemoveAll(name); errRemove != nil {
					t.Fatal(errRemove)
				}
				if errLink := os.Symlink(outside, name); errLink != nil {
					t.Skip("symlinks unavailable")
				}
			}
			switch tc {
			case "journal-link":
				link(root)
			case "claim-link":
				link(claim)
			case "receipt-link":
				link(receipt)
			case "loose-directory", "loose-file":
				if runtime.GOOS == "windows" {
					t.Skip("Unix permission bits")
				}
				if tc == "loose-directory" {
					if errChmod := os.Chmod(root, 0o755); errChmod != nil {
						t.Fatal(errChmod)
					}
				} else {
					if errWrite := os.WriteFile(receipt, []byte(PendingRefreshReceipt), 0o600); errWrite != nil {
						t.Fatal(errWrite)
					}
					if errChmod := os.Chmod(receipt, 0o644); errChmod != nil {
						t.Fatal(errChmod)
					}
				}
			case "directory-as-file":
				if errMkdir := os.Mkdir(receipt, 0o700); errMkdir != nil {
					t.Fatal(errMkdir)
				}
			case "truncated":
				if errWrite := os.WriteFile(receipt, nil, 0o600); errWrite != nil {
					t.Fatal(errWrite)
				}
			case "substituted-claim":
				journal := &FileRefreshJournal{Dir: dir}
				if errRemove := os.Remove(claim); errRemove != nil {
					t.Fatal(errRemove)
				}
				if ok, errClaim := journal.RefreshClaim(t.Context(), key); errClaim != nil || !ok {
					t.Fatal(errClaim)
				}
				if errRename := os.Rename(claim, claim+".saved"); errRename != nil {
					t.Fatal(errRename)
				}
				if errMkdir := os.Mkdir(claim, 0o700); errMkdir != nil {
					t.Fatal(errMkdir)
				}
				if journal.RefreshComplete(t.Context(), key, []byte("unexpected")) == nil {
					t.Fatal("published to a different claim")
				}
			}
			client := journalTestClient(dir, func(*http.Request) (*http.Response, error) {
				t.Fatal("unsafe path allowed token submission")
				return nil, nil
			})
			if _, errRefresh := client.RefreshTokens(t.Context(), "unsafe"); errRefresh == nil || strings.Contains(errRefresh.Error(), dir) {
				t.Fatalf("unsafe path error: %v", errRefresh)
			}
			if files, errRead := os.ReadDir(outside); errRead != nil || len(files) != 0 {
				t.Fatal("journal escaped its root", errRead)
			}
		})
	}
}

func TestFileRefreshJournalAliasAndChainLimit(t *testing.T) {
	dir := t.TempDir()
	alias := filepath.Join(t.TempDir(), "auth-link")
	if errLink := os.Symlink(dir, alias); errLink != nil {
		t.Skip("symlinks unavailable")
	}
	journal := &FileRefreshJournal{Dir: dir}
	other := &FileRefreshJournal{Dir: alias}
	if journal.RefreshJournalScope() != other.RefreshJournalScope() {
		t.Fatal("aliases did not share a flight")
	}
	putTestReceipt(t, journal, "start", "next", time.Now().Add(time.Hour))
	result, errRead := followRefreshReceipts(t.Context(), other, "start", refreshGrantKey(ClientID, "start"))
	if errRead != nil || result.RefreshToken != "next" {
		t.Fatal("alias failed to read receipt", errRead)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if claimed, errClaim := journal.RefreshClaim(canceled, refreshGrantKey(ClientID, "never")); claimed || !IsRefreshPreSendError(errClaim) {
		t.Fatal("canceled claim", errClaim)
	}
	memory := &memoryRefreshJournal{}
	grant := "x"
	for range maxRefreshChain {
		putTestReceipt(t, memory, grant, grant+"x", time.Now().Add(time.Hour))
		grant += "x"
	}
	if _, errChain := followRefreshReceipts(t.Context(), memory, "x", refreshGrantKey(ClientID, "x")); RefreshFailureStage(errChain) != "receipt-chain-limit" {
		t.Fatalf("unbounded receipt chain: %v", errChain)
	}
}
