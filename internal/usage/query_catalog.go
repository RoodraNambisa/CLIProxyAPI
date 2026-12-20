package usage

import (
	"hash/maphash"
	"strings"
)

// A snapshot tracks which catalog identities admit retained rows. Counting
// every row separately would expire a descending cursor whenever retention
// drops the oldest request from a still-active caller.
type detailCatalogMatches struct {
	identities               map[detailCatalogKey]struct{}
	distinct, rows, attempts uint64
}

type detailCatalogKey struct {
	caller, credential  string
	source, legacyRoute string
}

var detailMatchSeed = maphash.MakeSeed()

// Bound per-query memory even if every source is unique. For unusually
// diverse pages, prefer a conservative restart to a silently shifted offset.
const detailCatalogLimit = 1024

func (c *detailCatalogMatches) add(q *DetailQuery, d *RequestDetail, api string) {
	row := maphash.Comparable(detailMatchSeed, d.internalID)
	c.rows ^= row
	if len(c.identities) > detailCatalogLimit {
		return
	}
	var k detailCatalogKey
	if q.RequestPath != "" && d.RequestPath == "" {
		k.legacyRoute = api
	}
	if s := q.Search; s != nil {
		index := strings.TrimSpace(d.AuthIndex)
		_, caller := s.callers[api]
		_, credential := s.auths[index]
		switch {
		case caller && !d.APIFallback:
			k.caller = api
		case credential:
			k.credential = index
		case d.AttemptDetails.Len() != 0:
			// Two retry chains can end at the same credential but match different
			// earlier attempts. Keep their individual evidence without copying them.
			c.attempts ^= row
			return
		default:
			// A historical source depends on its original credential, and a
			// legacy path depends on the API not being a configured key.
			k.credential, k.source = index, d.Source
			if d.RequestPath == "" {
				k.legacyRoute = api
			}
		}
	}
	if _, seen := c.identities[k]; seen {
		return
	}
	if c.identities == nil {
		c.identities = make(map[detailCatalogKey]struct{})
	}
	c.identities[k] = struct{}{}
	c.distinct ^= maphash.Comparable(detailMatchSeed, k)
}

func (c *detailCatalogMatches) signature() uint64 {
	if len(c.identities) > detailCatalogLimit {
		return c.rows
	}
	return c.distinct ^ c.attempts
}
