package store

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/format/packfile"
	"github.com/go-git/go-git/v6/storage/memory"
)

// Compare like-for-like operations on a single ref without filesystem or
// transport latency. Each generation adds a different digest to one shard.
func BenchmarkGitRefreshShard(b *testing.B) {
	for _, size := range []int{1, 1024, 4096} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			db := memory.NewStorage()
			tip := plumbing.ZeroHash
			key := strings.Repeat("a", 2) + strings.Repeat("0", 62)
			for i := range size {
				name := fmt.Sprintf("aa%02x%060x", i%256, i)
				entry, err := readGitRefreshEntry(db, tip, name)
				if err != nil {
					b.Fatal(err)
				}
				change, err := entry.commit(db, tip, name, []byte(gitRefreshTestReceipt))
				if err != nil {
					b.Fatal(err)
				}
				tip = change.tip()
			}
			b.Run("read", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if e, err := readGitRefreshEntry(db, tip, key); err != nil || string(e.value) != gitRefreshTestReceipt {
						b.Fatal("lookup failed", err)
					}
				}
			})
			b.Run("pack", func(b *testing.B) {
				b.ReportAllocs()
				var n int
				var bytes int64
				for b.Loop() {
					e, err := readGitRefreshEntry(db, tip, key)
					if err != nil {
						b.Fatal(err)
					}
					dst := memory.NewStorage()
					change, err := e.commit(dst, tip, key, []byte(`{"stage":"response-read"}`))
					if err != nil {
						b.Fatal(err)
					}
					var w gitRefreshByteCounter
					if _, err = packfile.NewEncoder(&w, dst, true).Encode(change, 0); err != nil {
						b.Fatal(err)
					}
					bytes += int64(w)
					n = len(change)
				}
				b.ReportMetric(float64(bytes)/float64(b.N), "wire-B/op")
				b.ReportMetric(float64(n), "objects/op")
			})
		})
	}
}

type gitRefreshByteCounter int64

func (w *gitRefreshByteCounter) Write(p []byte) (int, error) {
	*w += gitRefreshByteCounter(len(p))
	return len(p), nil
}

// Include real durable ref updates and process/pack negotiation in addition
// to the isolated tree benchmark. All endpoints are local synthetic fixtures.
func BenchmarkGitRefreshJournal(b *testing.B) {
	for _, mode := range []string{"file", "wire"} {
		b.Run(mode, func(b *testing.B) {
			newJournal := func(b *testing.B) *gitRefreshJournal {
				dir, _ := newRefreshBare(b)
				j := newRefreshFixture(b, dir)
				if mode == "wire" {
					f := newGitRefreshTransport(b, dir)
					j = f.newWireJournal(b, filepath.Join(b.TempDir(), "mirror"), 0)
				}
				return j
			}
			key := strings.Repeat("a", 64)
			_, sealed := gitRefreshSealedFixture(b, "fake-grant", "rotated")
			b.Run("read", func(b *testing.B) {
				j := newJournal(b)
				requireRefreshClaim(b, j, key)
				if err := j.RefreshComplete(b.Context(), key, sealed); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					if v, err := j.RefreshRead(b.Context(), key); err != nil || len(v) != len(sealed) {
						b.Fatal("receipt lost", err)
					}
				}
			})
			b.Run("claim-complete", func(b *testing.B) {
				j := newJournal(b)
				b.ReportAllocs()
				i := 0
				for b.Loop() {
					k := fmt.Sprintf("aa%062x", i)
					requireRefreshClaim(b, j, k)
					if err := j.RefreshComplete(b.Context(), k, sealed); err != nil {
						b.Fatal(err)
					}
					i++
				}
			})
		})
	}
}
