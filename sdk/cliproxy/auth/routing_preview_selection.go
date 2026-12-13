package auth

import (
	"cmp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

// Count direct bindings in one pass. Avoid repeated per-credential scans or
// retaining any caller session identifiers alongside paginated rows.
func (s *SessionAffinitySelector) previewSessionCounts(now time.Time) map[string]int {
	c := s.cache
	if c == nil {
		return nil
	}
	c.mu.RLock()
	ids := make([]string, 0, len(c.entries))
	for _, e := range c.entries {
		if now.Before(e.expiresAt) && e.authGeneration == c.authGenerations[e.authID].generation {
			ids = append(ids, e.authID)
		}
	}
	c.mu.RUnlock()
	if len(ids) == 0 {
		return nil
	}
	counts := make(map[string]int)
	for _, id := range ids {
		counts[id]++
	}
	return counts
}

// Look up the opaque management handle without refreshing the binding's TTL.
// Cache keys contain caller identities and never cross the management boundary.
func (p *previewScope) findBinding() (string, bool) {
	s := p.selector
	if s == nil || s.cache == nil {
		return "", false
	}
	raw, ok := strings.CutPrefix(p.query.Binding, s.bindingPrefix+"session.")
	if !ok {
		return "", false
	}
	version, err := strconv.ParseUint(raw, 16, 64)
	if err != nil || version == 0 {
		return "", false
	}
	var key, id string
	c := s.cache
	c.mu.RLock()
	for k, e := range c.entries {
		if version == e.bindingVersion && e.expiresAt.After(p.AsOf) && e.authGeneration == c.authGenerations[e.authID].generation {
			key, id = k, e.authID
			break
		}
	}
	c.mu.RUnlock()
	if id == "" {
		return "", false
	}
	provider, rest, ok := strings.Cut(key, "::")
	sep := strings.LastIndex(rest, "::")
	if !ok || sep < 0 || p.query.Provider != "" && provider != p.query.Provider && provider != "mixed" {
		return "", false
	}
	model := canonicalModelKey(rest[sep+2:])
	if model != "" && p.query.Model != "" && model != p.query.Model {
		return "", false
	}
	if model != "" && p.query.Model == "" {
		p.query.Model = model
	}
	p.manager.mu.RLock()
	index := p.manager.authIndexesByID[id]
	unique := len(p.manager.authIDsByIndex[index]) == 1
	p.manager.mu.RUnlock()
	return index, index != "" && unique
}

func routingRowOrder(a, b *RoutingRow) int {
	if a.rank != 0 && b.rank != 0 && a.rank != b.rank {
		return cmp.Compare(a.rank, b.rank)
	}
	return cmp.Compare(a.sortKey, b.sortKey)
}

func (p *previewScope) finish() error {
	slices.SortFunc(p.Priorities, func(a, b *RoutingLayer) int { return cmp.Compare(b.Priority, a.Priority) })
	var websocket *RoutingLayer
	var first, boundLayer *RoutingLayer
	var bound *RoutingRow
	for _, l := range p.Priorities {
		if err := p.ctx.Err(); err != nil {
			return err
		}
		if l.Strategy == "fill-first" {
			slices.SortFunc(l.Rows, routingRowOrder)
		} else {
			slices.SortFunc(l.Rows, func(a, b *RoutingRow) int { return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Index, b.Index)) })
		}
		if first == nil && l.Available > 0 {
			first = l
		}
		for i := range l.Rows {
			r := l.Rows[i]
			r.sortKey = ""
			if p.BoundIndex != "" && p.BoundIndex == r.Index {
				bound, boundLayer = r, l
			}
			if websocket == nil && r.Reason == "" && r.Websocket && shouldPreferCodexWebsocket(p.ctx, r.Provider) && len(p.groups) == 1 {
				websocket = l
			}
		}
	}
	if p.BoundIndex != "" && bound == nil {
		return ErrRoutingBinding
	}
	if p.KeyBlock != "" {
		return nil
	}
	if websocket != nil {
		first = websocket
		p.WebsocketPreferred = true
	}
	if bound != nil {
		preferBinding := p.Across || first == boundLayer || p.query.Model != "" && registry.GetGlobalRegistry().ModelHasAvailabilityGate(p.query.Model)
		switch {
		case bound.Reason == "" && preferBinding && (!p.WebsocketPreferred || bound.Websocket):
			p.BindingState = "bound"
			p.First = &boundLayer.Priority
			bound.Candidate = true
			boundLayer.Candidates = 1
			p.Candidates = 1
			p.WebsocketPreferred = false
			return nil
		case p.Strict:
			p.BindingState = "strict_blocked"
			return nil
		case bound.Reason == "":
			p.BindingState = "higher_priority"
		case bound.Reason == "concurrency" && boundLayer.Spillover && (p.Across || first == nil || boundLayer.Priority >= first.Priority):
			p.BindingState = "spillover"
			if boundLayer.Queue.Enabled && (boundLayer.Queue.MaxWaiting <= 0 || boundLayer.Queued < boundLayer.Queue.MaxWaiting) {
				p.BindingState = "wait_then_spillover"
			}
		default:
			p.BindingState = "failover"
		}
	}
	if first == nil {
		return nil
	}
	p.First = &first.Priority
	// Fill groups are based on membership including temporarily cooling entries,
	// not a compacted list of only currently available entries.
	ordinal, group := 0, -1
	for i := range first.Rows {
		r := first.Rows[i]
		if p.WebsocketPreferred && !r.Websocket {
			continue
		}
		if first.Strategy == "fill-first" {
			switch r.Reason {
			case "", "rpm", "concurrency":
			case "cooldown", "quota", "unavailable":
				if r.RetryAt == 0 {
					continue
				}
			default:
				continue
			}
			slot := ordinal / max(first.FillRange, 1)
			ordinal++
			if r.Reason != "" {
				continue
			}
			if group == -1 {
				group = slot
			}
			if slot != group {
				break
			}
		}
		if r.Reason != "" {
			continue
		}
		r.Candidate = true
		p.Candidates++
		first.Candidates++
	}
	return nil
}
