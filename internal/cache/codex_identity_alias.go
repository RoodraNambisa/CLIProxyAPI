package cache

import (
	"container/list"
	"crypto/sha256"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"
)

const codexAliasShards = 64
const CodexIdentityAliasLimit = 100000
const CodexIdentityAliasBytes = 64 << 20
const CodexIdentityAliasMaxValue = 4 << 10
const CodexIdentityAliasTTL = time.Hour

// CodexIdentityAlias stores only protocol identifiers, never credential objects or bodies.
type CodexIdentityAlias struct {
	Original, Mapped, Scope, Generation, Role string
	SessionSlot                               string
	Converged                                 bool
}

type codexAliasEntry struct {
	key   [32]byte
	value CodexIdentityAlias
	used  time.Time
	bytes int
}
type codexAliasShard struct {
	count *atomic.Int64
	sync.Mutex
	entries map[[32]byte]*list.Element
	order   list.List
	bytes   int
}

// CodexIdentityAliases belongs to a routing manager or a standalone executor.
// The zero value allocates neither shards nor a timer until the first alias.
type CodexIdentityAliases struct {
	once    sync.Once
	count   atomic.Int64
	closed  atomic.Bool
	shards  []codexAliasShard
	now     func() time.Time
	timerMu sync.Mutex
	timer   *time.Timer
}

func NewCodexIdentityAliases() *CodexIdentityAliases { return &CodexIdentityAliases{} }

func (c *CodexIdentityAliases) initialize() {
	if c.closed.Load() {
		return
	}
	if c.now == nil {
		c.now = time.Now
	}
	c.shards = make([]codexAliasShard, codexAliasShards)
	for i := range c.shards {
		c.shards[i].count = &c.count
	}
}

func codexAliasKey(role, value string) [32]byte { return sha256.Sum256([]byte(role + "\x00" + value)) }
func (s *codexAliasShard) remove(e *list.Element) {
	item := e.Value.(*codexAliasEntry)
	delete(s.entries, item.key)
	s.count.Add(-1)
	s.bytes -= item.bytes
	s.order.Remove(e)
	if len(s.entries) == 0 {
		s.entries = nil
	}
}

func (c *CodexIdentityAliases) Put(v CodexIdentityAlias) {
	size := len(v.Original) + len(v.Mapped)
	if c == nil || c.closed.Load() || v.Mapped == "" || size > CodexIdentityAliasMaxValue || v.Scope == "" {
		return
	}
	if v.Converged {
		v.Original = ""
	}
	size = len(v.Original) + len(v.Mapped) + len(v.Scope) + len(v.Generation) + len(v.Role) + len(v.SessionSlot)
	if size > CodexIdentityAliasBytes/codexAliasShards {
		return
	}
	c.once.Do(c.initialize)
	if c.closed.Load() {
		return
	}
	key := codexAliasKey(v.Role, v.Mapped)
	index := int(key[0]) % codexAliasShards
	s := &c.shards[index]
	s.Lock()
	defer s.Unlock()
	if c.closed.Load() {
		return
	}
	now := c.now()
	if e := s.entries[key]; e != nil {
		old := e.Value.(*codexAliasEntry)
		if old.value.Scope == v.Scope && old.value.Generation == v.Generation && (old.value.Converged || old.value.Original != v.Original) {
			v.Converged = true
			v.Original = ""
		}
		if old.value == v {
			old.used = now
			s.order.MoveToFront(e)
			return
		}
		s.remove(e)
	}
	if v.Converged {
		v.Original = ""
	}
	v.Original = strings.Clone(v.Original)
	v.Mapped = strings.Clone(v.Mapped)
	v.Scope = strings.Clone(v.Scope)
	v.Role = strings.Clone(v.Role)
	v.Generation = strings.Clone(v.Generation)
	v.SessionSlot = strings.Clone(v.SessionSlot)
	size = len(v.Original) + len(v.Mapped) + len(v.Scope) + len(v.Generation) + len(v.Role) + len(v.SessionSlot)
	countLimit := CodexIdentityAliasLimit / codexAliasShards
	if index < CodexIdentityAliasLimit%codexAliasShards {
		countLimit++
	}
	for s.order.Len() > 0 && (s.order.Len() >= countLimit || s.bytes+size > CodexIdentityAliasBytes/codexAliasShards) {
		s.remove(s.order.Back())
	}
	if s.entries == nil {
		s.entries = make(map[[32]byte]*list.Element)
	}
	e := s.order.PushFront(&codexAliasEntry{key: key, value: v, used: now, bytes: size})
	s.entries[key] = e
	s.bytes += size
	if c.count.Add(1) == 1 {
		c.startExpiry()
	}
}

// Only the first entry after an idle period starts a timer. Never hold
// timerMu while taking a shard lock.
func (c *CodexIdentityAliases) startExpiry() {
	c.timerMu.Lock()
	defer c.timerMu.Unlock()
	if c.timer != nil || c.closed.Load() || c.count.Load() == 0 {
		return
	}
	// A timer must not keep an abandoned standalone executor alive for the TTL.
	owner := weak.Make(c)
	c.timer = time.AfterFunc(time.Minute, func() {
		if live := owner.Value(); live != nil {
			live.expire()
		}
	})
}

func (c *CodexIdentityAliases) expire() {
	c.Prune()
	c.timerMu.Lock()
	defer c.timerMu.Unlock()
	if !c.closed.Load() && c.count.Load() > 0 {
		c.timer.Reset(time.Minute)
	} else {
		c.timer = nil
	}
}

// Close releases identifiers and prevents late responses from repopulating
// this store. A manager can retire before its last response reaches a client.
func (c *CodexIdentityAliases) Close() {
	if c == nil {
		return
	}
	c.closed.Store(true)
	// Wait for any concurrent first writer without allocating an idle store.
	c.once.Do(c.initialize)
	c.timerMu.Lock()
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	c.timerMu.Unlock()
	for i := range c.shards {
		s := &c.shards[i]
		s.Lock()
		c.count.Add(-int64(s.order.Len()))
		s.entries = nil
		s.order.Init()
		s.bytes = 0
		s.Unlock()
	}
}

func (c *CodexIdentityAliases) Get(role, value string) (CodexIdentityAlias, bool) {
	if c == nil || value == "" || c.count.Load() == 0 || c.closed.Load() {
		return CodexIdentityAlias{}, false
	}
	key := codexAliasKey(role, value)
	s := &c.shards[int(key[0])%codexAliasShards]
	s.Lock()
	defer s.Unlock()
	e := s.entries[key]
	if e == nil {
		return CodexIdentityAlias{}, false
	}
	v := e.Value.(*codexAliasEntry)
	now := c.now()
	if now.Sub(v.used) >= CodexIdentityAliasTTL {
		s.remove(e)
		return CodexIdentityAlias{}, false
	}
	v.used = now
	s.order.MoveToFront(e)
	return v.value, true
}

func (c *CodexIdentityAliases) Prune() {
	if c == nil || c.count.Load() == 0 || c.closed.Load() {
		return
	}
	now := c.now()
	for i := range c.shards {
		s := &c.shards[i]
		s.Lock()
		for e := s.order.Back(); e != nil; e = s.order.Back() {
			if now.Sub(e.Value.(*codexAliasEntry).used) < CodexIdentityAliasTTL {
				break
			}
			s.remove(e)
		}
		s.Unlock()
	}
}

func (c *CodexIdentityAliases) RemoveGeneration(scope, generation string) {
	if c == nil || c.count.Load() == 0 || c.closed.Load() {
		return
	}
	for i := range c.shards {
		s := &c.shards[i]
		s.Lock()
		for _, e := range s.entries {
			v := e.Value.(*codexAliasEntry).value
			if v.Scope == scope && v.Generation == generation {
				s.remove(e)
			}
		}
		s.Unlock()
	}
}

// Canonical normalizes only known one-to-one session aliases.
func (c *CodexIdentityAliases) Canonical(value string) string {
	for _, role := range []string{"conversation", "cache"} {
		if v, ok := c.Get(role, value); ok && !v.Converged {
			return v.Original
		}
	}
	return value
}
