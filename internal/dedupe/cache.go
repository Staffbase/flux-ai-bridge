// Copyright 2026, Staffbase SE and contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package dedupe owns the admission record of "we've already analysed this".
// The primary identity is per-PR-head: (namespace, kustomization, PR number,
// PR head SHA) via MarkPRIfNew — a PR is analysed once per its own head
// commit, optionally re-admitted after DEDUPE_PR_REEVAL_TTL. The processor
// (admission + rollback) and main.go (construction)
// share one Cache. The same store also keeps per-PR outcome records and the
// per-PR scope roster used for label aggregation.
//
// Without dedupe, Flux's periodic ReconciliationSucceeded re-fires on every
// Kustomization.spec.interval (typically 1–5 minutes) would cause the bridge
// to re-post the same analysis indefinitely. An admission entry is evicted by:
//
//   - the processor's deferred rollback when delivery failed (ForgetPR)
//   - a rate-limit cooldown lapsing (ExpirePR)
//   - DEDUPE_PR_REEVAL_TTL expiry (per-PR-head re-eval floor)
//   - in-memory backend only: the LRU bound (default capacity 4096) and
//     process restart. The Redis/Valkey backend has NO capacity bound —
//     records the caller wants kept forever get the WithMaxTTL backstop
//     (DEDUPE_PERSISTENCE_MAX_TTL) instead, so Redis can't fill up.
//
// Three configuration modes for the in-memory backend (the Redis backend
// ignores DEDUPE_TTL entirely):
//
//   - **No expiry** (NewNoExpiry, the default in main.go): entries persist
//     until evicted as above.
//   - **TTL** (New with positive ttl): entries expire after ttl. Useful for
//     operators wanting periodic refresh-posts on long-lived PRs.
//   - **Disabled** (New with ttl <= 0): every MarkPRIfNew returns true. Used
//     by tests and by operators setting DEDUPE_TTL=0 (or any zero duration).
package dedupe

import (
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	expirable "github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/redis/go-redis/v9"
)

// Key is the dedupe identity: one Kustomization, one PR, at one PR head
// commit — the same no matter how many times Flux re-fires its Alert, which
// severity/reason the event carries, or how far the source branch advanced
// underneath an unchanged PR.
//
// Severity is intentionally NOT in the key: the bridge's contract is "one
// analysis per PR head." A pod that crashes 10 min after a healthy analysis
// produces an error event for the same head — that does not trigger a fresh
// analysis until a new commit (or the re-eval floor, if configured). This
// keeps the PR comment stable and tied to deploys.
type Key struct {
	Namespace string
	Name      string
	PR        int
	SHA       string // the PR's own head commit
}

// store abstracts over the expirable and non-expirable LRU implementations
// from hashicorp/golang-lru/v2 so the Cache wrapper doesn't care which it
// holds. The three methods we use match across both types.
type store interface {
	Get(Key) (time.Time, bool)
	Add(Key, time.Time) bool
	Remove(Key) bool
}

// Cache is the only public type. Zero value is unusable; use New or
// NewNoExpiry. A Cache with a nil store is the "disabled" form — every
// method is a safe no-op, MarkPRIfNew always reports true.
//
// Safe for concurrent use.
type Cache struct {
	mu sync.Mutex
	s  store // nil = disabled
	// outcomes is a best-effort side-channel recording the LAST analysis
	// outcome per (ns, name, PR, head) — used ONLY by the re-eval-failed-only
	// optimization to skip re-polling a previously-healthy PR-head. It is NOT a
	// correctness mechanism (the atomic mark above still guarantees
	// at-most-once); a miss just means we re-poll as usual. nil for the
	// Redis-backed Cache (which stores outcomes via redisStore.client) and for
	// the disabled Cache.
	outcomes *lru.Cache[Key, string]
	// labels holds, per PR-head, a map of Kustomization scope ("<ns>/<name>") →
	// last analysis outcome — so the processor can set a PR label reflecting ALL
	// Kustomizations on the PR (any failure → flux-failed; all success →
	// flux-success) instead of last-writer-wins. Best-effort, like outcomes; nil
	// for the Redis-backed Cache (stored via redisStore.client as a HASH) and the
	// disabled Cache. In-memory mode is per-replica, so correct cross-Kustomization
	// aggregation across multiple replicas needs the persistent (Redis) backend.
	labels *lru.Cache[string, map[string]string]
	// reevals counts TTL re-evaluations per (ns, name, PR, head) — consulted by
	// the DEDUPE_PR_REEVAL_MAX cap. Best-effort like outcomes: a lost count just
	// means an extra re-eval, never a correctness issue. nil for the
	// Redis-backed Cache (counted via INCR) and the disabled Cache.
	reevals *lru.Cache[Key, int]
	// visits holds, per PR, the head visit the bridge last recorded ("head|
	// epoch", see PRHeadEpoch). Its own LRU, so the per-head label state can't
	// evict it: a lost visit makes a return to an earlier head look like that
	// head's first visit, whose admission marks may still be held. nil for
	// the Redis-backed Cache (a HASH) and the disabled Cache.
	visits *lru.Cache[string, string]
	// lostVisits counts visits the visits LRU evicted; see FirstVisitEpoch.
	lostVisits atomic.Uint64
	// cooldowns holds, per admission mark, the time an ExpirePR cooldown lapses
	// — the in-memory stand-in for a Redis key expiry. nil for the Redis-backed
	// Cache (EXPIRE) and the disabled Cache.
	cooldowns *lru.Cache[Key, time.Time]
}

// RedisClient returns the underlying go-redis client when the Cache is
// backed by Redis/Valkey (single-node or Sentinel), or nil for the
// in-memory and disabled forms. Exposed so other packages can share the
// connection without re-reading env vars — specifically the fetchcache
// package reuses this client for the persistent-cache backend so the
// operator only configures Valkey once.
func (c *Cache) RedisClient() *redis.Client {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if r, ok := c.s.(*redisStore); ok {
		return r.client
	}
	return nil
}

// New constructs a TTL-bounded Cache. ttl <= 0 returns a disabled cache
// (callers should prefer NewNoExpiry for the commit-driven contract).
// capacity <= 0 falls back to 4096 entries.
func New(ttl time.Duration, capacity int) *Cache {
	if ttl <= 0 {
		return &Cache{}
	}
	if capacity <= 0 {
		capacity = 4096
	}
	outcomes, _ := lru.New[Key, string](capacity)
	labels, _ := lru.New[string, map[string]string](capacity)
	reevals, _ := lru.New[Key, int](capacity)
	cooldowns, _ := lru.New[Key, time.Time](capacity)
	c := &Cache{s: expirable.NewLRU[Key, time.Time](capacity, nil, ttl), outcomes: outcomes, labels: labels, reevals: reevals, cooldowns: cooldowns}
	c.visits = c.newVisits(capacity)
	return c
}

// NewNoExpiry constructs a Cache whose entries never expire. Eviction is
// driven exclusively by the LRU capacity bound, explicit ForgetPR calls
// (pipeline error → retry next event), ExpirePR cooldowns, and process
// restart.
// This is the default mode and matches the bridge's event-driven contract:
// a SHA is processed exactly once until something real changes.
func NewNoExpiry(capacity int) *Cache {
	if capacity <= 0 {
		capacity = 4096
	}
	c, _ := lru.New[Key, time.Time](capacity)
	outcomes, _ := lru.New[Key, string](capacity)
	labels, _ := lru.New[string, map[string]string](capacity)
	reevals, _ := lru.New[Key, int](capacity)
	cooldowns, _ := lru.New[Key, time.Time](capacity)
	cache := &Cache{s: c, outcomes: outcomes, labels: labels, reevals: reevals, cooldowns: cooldowns}
	cache.visits = cache.newVisits(capacity)
	return cache
}

// newVisits builds the in-memory visits LRU, counting its evictions.
func (c *Cache) newVisits(capacity int) *lru.Cache[string, string] {
	visits, _ := lru.NewWithEvict(capacity, func(string, string) { c.lostVisits.Add(1) })
	return visits
}

// WithMaxTTL sets the backstop expiry for Redis-backed records written with
// "never expire" semantics (admission marks without a re-eval floor, outcome
// and label records), so they can't accumulate in Redis forever. A positive
// ttl passed by a caller still wins. d <= 0 disables the backstop. No-op for
// the in-memory backend, which is LRU-bounded and dies with the process. Call
// before the Cache is shared. Returns c for chaining.
func (c *Cache) WithMaxTTL(d time.Duration) *Cache {
	if c == nil {
		return nil
	}
	if r, ok := c.s.(*redisStore); ok {
		r.maxTTL = max(d, 0)
	}
	return c
}

// Available reports whether admission writes can be expected to work. It only
// costs a round-trip after a Redis admission write failed: then it PINGs, and
// a reply clears the failure. Always true for the in-memory and disabled
// forms. The processor checks it before GitHub lookups, so a Redis outage —
// during which every PR would be skipped as dedupe_unhealthy anyway — doesn't
// keep spending GitHub rate limit on PR resolution.
func (c *Cache) Available() bool {
	if c == nil {
		return true
	}
	r, ok := c.s.(*redisStore)
	if !ok || r.lastFailure.Load() == 0 {
		return true
	}
	return r.ping()
}

// MarkPRIfNew is the per-PR-head write-path primitive. It records that PR
// `pr` (in Kustomization scope ns/name) has been analysed at head commit
// `headSHA`, returning true exactly once per (ns, name, pr, headSHA) — so an
// open PR is commented on once per push to its OWN branch, regardless of how
// many times the Flux source revision advances underneath it.
//
// ttl is the re-evaluation floor: 0 keeps the record forever (analyse a given
// PR-head exactly once); a positive ttl lets the record expire so a later
// event re-admits the same PR-head, catching runtime drift (a pod that starts
// crashlooping minutes after a green deploy) without a new commit. The comment
// layer is idempotent, so a re-eval that finds identical state touches nothing.
//
// The floor also applies to marks that predate it, so enabling
// DEDUPE_PR_REEVAL_TTL on a running install picks up already-analysed PR-heads
// instead of leaving them deduped forever: the in-memory backend compares the
// mark's stored timestamp against ttl on every call, and the Redis backend
// lowers the expiry of pre-floor marks (none, or the longer backstop) via
// EXPIRE LT (requires Redis ≥ 7.0 / Valkey), so they self-free one window after
// their next event.
//
// Returns (false, err) when the backend is unreachable (Redis down, auth
// misconfigured): callers MUST fail closed and skip the PR — without dedupe
// coordination there's no at-most-once analysis across replicas, and every
// Flux re-fire would re-run the LLM and re-post. A nil or disabled cache
// reports every PR-head as new (true, nil). Redis enforces atomicity with
// SET NX (cross-replica safe); in memory it's the local mutex.
func (c *Cache) MarkPRIfNew(ns, name string, pr int, headSHA string, ttl time.Duration) (bool, error) {
	if c == nil || c.s == nil {
		return true, nil
	}
	key := Key{Namespace: ns, Name: name, PR: pr, SHA: headSHA}
	if r, ok := c.s.(*redisStore); ok {
		return r.markIfNewAtomic(key, time.Now(), ttl)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if t, hit := c.s.Get(key); hit {
		// An ExpirePR cooldown replaces the floor: the mark lapses at the
		// cooldown's end, like a Redis key whose expiry EXPIRE rewrote.
		if until, cooling := c.cooldowns.Get(key); cooling {
			if time.Now().Before(until) {
				return false, nil
			}
			c.cooldowns.Remove(key)
			c.s.Add(key, time.Now())
			return true, nil
		}
		// In-memory floor: an expirable LRU already drops entries past its
		// global ttl, but when this cache is non-expirable we enforce the
		// per-call floor here by re-admitting once the prior mark is older
		// than ttl. ttl<=0 means "never re-admit".
		if ttl > 0 && time.Since(t) >= ttl {
			c.s.Add(key, time.Now())
			return true, nil
		}
		return false, nil
	}
	// The cooldown is the mark's expiry, like a Redis EXPIRE: a mark the
	// TTL cache dropped (its global ttl shorter than the cooldown) still
	// dedupes until the cooldown ends, so a rate-limited PR doesn't hit
	// GitHub again before the limit resets.
	if until, cooling := c.cooldowns.Get(key); cooling && time.Now().Before(until) {
		return false, nil
	}
	// A lapsed cooldown must not cut this fresh mark short.
	c.cooldowns.Remove(key)
	c.s.Add(key, time.Now())
	return true, nil
}

// ForgetPR removes a per-PR-head admission record (the MarkPRIfNew inverse).
// Used when the analysis pipeline fails after the mark was committed, so the
// next event re-admits the PR instead of being silently skipped. No-op on a
// nil or disabled cache.
func (c *Cache) ForgetPR(ns, name string, pr int, headSHA string) {
	if c == nil || c.s == nil {
		return
	}
	key := Key{Namespace: ns, Name: name, PR: pr, SHA: headSHA}
	// Redis is its own synchronization point — holding c.mu across the
	// network round-trip (up to opTimeout) would serialize every other
	// dedupe operation behind a slow Valkey. Same bypass as MarkPRIfNew.
	if r, ok := c.s.(*redisStore); ok {
		r.Remove(key)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.s.Remove(key)
	c.cooldowns.Remove(key)
}

// MaxCooldown caps ExpirePR's cooldown. The Redis backend relies on it: an
// admission mark expiring within MaxCooldown may be a cooldown, so the
// re-eval floor migration leaves it alone (see markIfNewAtomic). GitHub
// rate-limit cooldowns are clamped to the same hour.
const MaxCooldown = time.Hour

// ExpirePR keeps a per-PR-head admission record but makes it lapse after d —
// a cooldown, between ForgetPR (re-admit on the next event) and keeping the
// mark (never re-admit at this head). Used when delivery hit a GitHub rate
// limit: Flux's re-fires stay deduped until the limit has reset, then the
// next event re-admits the PR. d <= 0 is ForgetPR, and d is capped at
// MaxCooldown. No-op on a nil or disabled cache.
func (c *Cache) ExpirePR(ns, name string, pr int, headSHA string, d time.Duration) {
	if c == nil || c.s == nil {
		return
	}
	d = min(d, MaxCooldown)
	if d <= 0 {
		c.ForgetPR(ns, name, pr, headSHA)
		return
	}
	key := Key{Namespace: ns, Name: name, PR: pr, SHA: headSHA}
	if r, ok := c.s.(*redisStore); ok {
		r.expire(key, d)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, hit := c.s.Get(key); hit {
		c.cooldowns.Add(key, time.Now().Add(d))
	}
}

// RecordPROutcome stores the most recent analysis outcome for a (PR, head) so
// a later re-eval can decide whether re-polling is worthwhile (see
// DedupeReEvalFailedOnly). Best-effort: a write failure or eviction only costs
// us the optimization (we re-poll), never correctness. ttl bounds the
// Redis-backed record so orphaned entries self-clean after a PR-head goes
// quiet; the in-memory store ignores ttl (it's LRU-bounded). No-op on a
// nil/disabled cache.
func (c *Cache) RecordPROutcome(ns, name string, pr int, headSHA, outcome string, ttl time.Duration) {
	if c == nil || c.s == nil {
		return
	}
	key := Key{Namespace: ns, Name: name, PR: pr, SHA: headSHA}
	if r, ok := c.s.(*redisStore); ok {
		r.setOutcome(key, outcome, ttl)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.outcomes != nil {
		c.outcomes.Add(key, outcome)
	}
}

// LastPROutcome returns the outcome recorded by the last analysis of this
// (PR, head), or ("", false) if none is known (never analysed, evicted,
// expired, or store unreachable). Callers treat "not found" as "must analyse".
func (c *Cache) LastPROutcome(ns, name string, pr int, headSHA string) (string, bool) {
	if c == nil || c.s == nil {
		return "", false
	}
	key := Key{Namespace: ns, Name: name, PR: pr, SHA: headSHA}
	if r, ok := c.s.(*redisStore); ok {
		return r.getOutcome(key)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.outcomes == nil {
		return "", false
	}
	return c.outcomes.Get(key)
}

// IncrPRReEval bumps and returns this (PR, head)'s re-evaluation count — the
// processor calls it after an analysis whose outcome was failed/warning (and
// on exhausted-skip windows, to keep the streak's record alive); healthy
// analyses don't touch it, so the budget meters FAILING work only. Best-effort
// like the outcome records: on a backend error it returns 0, which callers
// read as "cap not reached, keep going" — the cost profile degrades to the
// uncapped behavior, never blocks an analysis. ttl bounds the Redis record and
// is refreshed on every call, so an actively-failing head keeps its count
// while a quiet or healthy one self-cleans (after which a head that drifts
// unhealthy later gets a fresh budget — consistent with its outcome record
// expiring too). The in-memory store ignores ttl (LRU-bounded). Always 0 on a
// nil/disabled cache.
func (c *Cache) IncrPRReEval(ns, name string, pr int, headSHA string, ttl time.Duration) int {
	if c == nil || c.s == nil {
		return 0
	}
	key := Key{Namespace: ns, Name: name, PR: pr, SHA: headSHA}
	if r, ok := c.s.(*redisStore); ok {
		return r.incrReEval(key, ttl)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reevals == nil {
		return 0
	}
	n, _ := c.reevals.Get(key)
	n++
	c.reevals.Add(key, n)
	return n
}

// PRReEvalCount peeks the (PR, head)'s re-evaluation count without touching
// it — the processor's pre-analysis budget check. 0 on miss/error/disabled
// (fail-open: no count, no cap).
func (c *Cache) PRReEvalCount(ns, name string, pr int, headSHA string) int {
	if c == nil || c.s == nil {
		return 0
	}
	key := Key{Namespace: ns, Name: name, PR: pr, SHA: headSHA}
	if r, ok := c.s.(*redisStore); ok {
		return r.getReEval(key)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reevals == nil {
		return 0
	}
	n, _ := c.reevals.Get(key)
	return n
}

// labelStateKey identifies the per-PR-head scope→outcome map. Keyed by
// owner/repo/PR/head so two repos (or two heads of one PR) never share state.
func labelStateKey(owner, repo string, pr int, headSHA string) string {
	return owner + "/" + repo + ":pr" + strconv.Itoa(pr) + ":" + headSHA
}

// PutScopeOutcome records Kustomization `scope`'s latest analysis outcome for a
// PR-head, into the map the label aggregator reads. ttl bounds the Redis-backed
// record (refreshed on each call); the in-memory store is LRU-bounded and
// ignores ttl. No-op on a nil/disabled cache.
func (c *Cache) PutScopeOutcome(owner, repo string, pr int, headSHA, scope, outcome string, ttl time.Duration) {
	if c == nil || c.s == nil {
		return
	}
	key := labelStateKey(owner, repo, pr, headSHA)
	if r, ok := c.s.(*redisStore); ok {
		r.hsetScopeOutcome(key, scope, outcome, ttl)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.labels == nil {
		return
	}
	prev, _ := c.labels.Get(key)
	next := make(map[string]string, len(prev)+1)
	for k, v := range prev {
		next[k] = v
	}
	next[scope] = outcome
	c.labels.Add(key, next)
}

// TouchScopeOutcomes renews the expiry of a PR-head's scope→outcome map
// without writing a value, so a head whose events keep being skipped keeps the
// outcomes its label is re-asserted from, and a concurrent delivery's newer
// outcome is never overwritten. A missing map stays missing. Best-effort; in
// memory it marks the map as recently used, so the LRU keeps it.
func (c *Cache) TouchScopeOutcomes(owner, repo string, pr int, headSHA string, ttl time.Duration) {
	if c == nil || c.s == nil {
		return
	}
	key := labelStateKey(owner, repo, pr, headSHA)
	if r, ok := c.s.(*redisStore); ok {
		r.expireLabelState(key, ttl)
		return
	}
	c.touchLabelState(key)
}

// touchLabelState marks an in-memory label-state entry as recently used, so
// the LRU evicts entries no event needs before it.
func (c *Cache) touchLabelState(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.labels != nil {
		c.labels.Get(key)
	}
}

// RemoveScopeOutcome drops a Kustomization scope from a PR-head's map (used when
// a PR no longer touches that Kustomization). Returns true if the scope was
// present, and the backend error, so a de-scope whose outcome stays can be
// retried instead of rewriting the label from the stale outcome.
func (c *Cache) RemoveScopeOutcome(owner, repo string, pr int, headSHA, scope string) (bool, error) {
	if c == nil || c.s == nil {
		return false, nil
	}
	key := labelStateKey(owner, repo, pr, headSHA)
	if r, ok := c.s.(*redisStore); ok {
		return r.hdelScopeOutcome(key, scope)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.labels == nil {
		return false, nil
	}
	prev, ok := c.labels.Get(key)
	if !ok {
		return false, nil
	}
	if _, present := prev[scope]; !present {
		return false, nil
	}
	next := make(map[string]string, len(prev))
	for k, v := range prev {
		if k != scope {
			next[k] = v
		}
	}
	c.labels.Add(key, next)
	return true, nil
}

// ScopeOutcomes returns the PR-head's scope→outcome map (a copy), or an empty
// map. The processor aggregates these into a single label.
func (c *Cache) ScopeOutcomes(owner, repo string, pr int, headSHA string) map[string]string {
	if c == nil || c.s == nil {
		return nil
	}
	key := labelStateKey(owner, repo, pr, headSHA)
	if r, ok := c.s.(*redisStore); ok {
		return r.hgetallScopeOutcomes(key)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.labels == nil {
		return nil
	}
	prev, ok := c.labels.Get(key)
	if !ok {
		return nil
	}
	out := make(map[string]string, len(prev))
	for k, v := range prev {
		out[k] = v
	}
	return out
}

// rosterKey identifies the per-PR (head-INDEPENDENT) set of Kustomization
// scopes the bridge has attributed the PR to. Unlike labelStateKey it carries no
// head SHA, so the roster persists across the PR's commits — a new push must not
// make the bridge forget which Kustomizations the PR is known to touch. The
// processor uses it to decide when a SUCCESS aggregate is "complete" enough to
// label (every known scope has reported for the current head) vs. still partial.
func rosterKey(owner, repo string, pr int) string {
	return owner + "/" + repo + ":pr" + strconv.Itoa(pr) + ":roster"
}

// headScopesHead is the label-state "head" under which a PR head's expected
// Kustomizations are kept (see AddHeadScope). Head SHAs carry no ':', so it
// can't collide with a visit's scope outcomes.
func headScopesHead(head string) string {
	return "expect:" + strings.ToLower(head)
}

// headScopeRetired marks a Kustomization the head retired (it reported its
// own removal there): kept, so a backfill can't add it again, but not read as
// expected.
const headScopeRetired = "retired"

// AddHeadScope records that `scope` belongs to the PR head `head`: it
// reported on a visit to the head. Unlike a visit's scope outcomes, the set
// is per head and carried across visits, until the head de-scopes
// (RemoveHeadScope) or retires (RetireHeadScope) the scope, so a return to the
// head knows every Kustomization it carries even when its last visit ended
// before all of them reported. A report replaces a retirement: the
// Kustomization is there after all. ttl bounds the Redis record, refreshed on
// each call. The error is the backend's, so a delivery whose scope wasn't
// recorded can be retried.
func (c *Cache) AddHeadScope(owner, repo string, pr int, head, scope string, ttl time.Duration) error {
	return c.setHeadScope(owner, repo, pr, head, scope, rosterListed, false, ttl)
}

// WriteHeadScopes writes several entries of the head's set at once: scope →
// retired (see RetireHeadScope), for a set rebuilt from recorded outcomes
// rather than from reports. With onlyIfAbsent, entries already there are
// left as they are (a report or retirement since is newer); without, all of
// them land in one write or none do, for filling a set that has none yet. The
// error is the backend's.
func (c *Cache) WriteHeadScopes(owner, repo string, pr int, head string, entries map[string]bool, onlyIfAbsent bool, ttl time.Duration) error {
	if c == nil || c.s == nil || len(entries) == 0 {
		return nil
	}
	fields := make(map[string]string, len(entries))
	for scope, retired := range entries {
		fields[scope] = rosterListed
		if retired {
			fields[scope] = headScopeRetired
		}
	}
	key := labelStateKey(owner, repo, pr, headScopesHead(head))
	if r, ok := c.s.(*redisStore); ok {
		return r.hsetFields(key, fields, onlyIfAbsent, ttl)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.labels == nil {
		return nil
	}
	prev, _ := c.labels.Get(key)
	next := make(map[string]string, len(prev)+len(fields))
	for k, v := range prev {
		next[k] = v
	}
	for f, v := range fields {
		if _, present := next[f]; !present || !onlyIfAbsent {
			next[f] = v
		}
	}
	c.labels.Add(key, next)
	return nil
}

// RetireHeadScope records that the head retired `scope`: the Kustomization
// reported its own removal there, so a return to the head doesn't wait for
// it. The error is the backend's.
func (c *Cache) RetireHeadScope(owner, repo string, pr int, head, scope string, ttl time.Duration) error {
	return c.setHeadScope(owner, repo, pr, head, scope, headScopeRetired, false, ttl)
}

func (c *Cache) setHeadScope(owner, repo string, pr int, head, scope, value string, onlyIfAbsent bool, ttl time.Duration) error {
	if c == nil || c.s == nil {
		return nil
	}
	key := labelStateKey(owner, repo, pr, headScopesHead(head))
	if r, ok := c.s.(*redisStore); ok {
		return r.hsetFields(key, map[string]string{scope: value}, onlyIfAbsent, ttl)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.labels == nil {
		return nil
	}
	prev, _ := c.labels.Get(key)
	if _, present := prev[scope]; present && onlyIfAbsent {
		return nil
	}
	next := make(map[string]string, len(prev)+1)
	for k, v := range prev {
		next[k] = v
	}
	next[scope] = value
	c.labels.Add(key, next)
	return nil
}

// RemoveHeadScope drops `scope` from the head's set (the head de-scoped it),
// with the backend error.
func (c *Cache) RemoveHeadScope(owner, repo string, pr int, head, scope string) error {
	_, err := c.RemoveScopeOutcome(owner, repo, pr, headScopesHead(head), scope)
	return err
}

// ReadHeadScopes returns the head's set: scope → retired (see
// RetireHeadScope); empty when the head has none. The error is the backend's:
// a return to the head that can't read it can't tell which Kustomizations its
// flux-success must wait for.
func (c *Cache) ReadHeadScopes(owner, repo string, pr int, head string) (map[string]bool, error) {
	m, err := c.readLabelState(labelStateKey(owner, repo, pr, headScopesHead(head)))
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(m))
	for scope, v := range m {
		out[scope] = v == headScopeRetired
	}
	return out, nil
}

// TouchHeadScopes renews the expiry of a head's set without changing it, so
// it lives as long as the head's outcomes and the PR roster that skipped
// events renew: an expired set would be rebuilt from the outcomes of the
// head's current visit only. Best-effort; in memory it marks the set as
// recently used.
func (c *Cache) TouchHeadScopes(owner, repo string, pr int, head string, ttl time.Duration) {
	if c == nil || c.s == nil {
		return
	}
	key := labelStateKey(owner, repo, pr, headScopesHead(head))
	if r, ok := c.s.(*redisStore); ok {
		r.expireLabelState(key, ttl)
		return
	}
	c.touchLabelState(key)
}

// ReadScopeOutcomes is ScopeOutcomes with the backend read error, for a
// caller that must not mistake an unreadable map for an empty one.
func (c *Cache) ReadScopeOutcomes(owner, repo string, pr int, headSHA string) (map[string]string, error) {
	return c.readLabelState(labelStateKey(owner, repo, pr, headSHA))
}

// ListPRScope is AddPRScope with the backend error, for a caller that must not
// go on when the scope didn't land on the roster.
func (c *Cache) ListPRScope(owner, repo string, pr int, scope string, ttl time.Duration) error {
	return c.setPRScope(owner, repo, pr, scope, rosterListed, ttl)
}

// Roster entry values. A listed scope is one the PR is attributed to. A
// descoping scope is one whose de-scope has not finished: the PR no longer
// touches it, but the label rewrite that drops it from the aggregate hasn't
// succeeded yet. The entry is the retry state for that rewrite, so it stays
// until the rewrite lands; roster reads skip it, so it never holds
// flux-success.
const (
	rosterListed    = "1"
	rosterDescoping = "descoping"
)

// AddPRScope records that `scope` is one of the Kustomizations this PR touches
// (head-independent roster). ttl bounds the Redis record, refreshed each call;
// the in-memory store is LRU-bounded and ignores ttl. No-op on a nil cache.
// It replaces a pending de-scope of the same scope: the PR touches it again.
func (c *Cache) AddPRScope(owner, repo string, pr int, scope string, ttl time.Duration) {
	if err := c.setPRScope(owner, repo, pr, scope, rosterListed, ttl); err != nil {
		slog.Default().Warn("dedupe: redis HSET label-state failed (best-effort)",
			"key", rosterKey(owner, repo, pr), "scope", scope, "error", err.Error())
	}
}

// headEpochKey holds the PR head the bridge last confirmed as live, and the
// epoch of that visit (see PRHeadEpoch).
func headEpochKey(owner, repo string, pr int) string {
	return owner + "/" + repo + ":pr" + strconv.Itoa(pr) + ":head"
}

// PRHeadEpoch returns the PR head the bridge last confirmed as live and that
// visit's epoch; ok is false when none is recorded. The epoch tells apart
// visits to the same head, so a PR that returns to a head it had left (a
// force-push back) has that visit analysed afresh. The error is the backend's,
// so the caller can fail closed.
func (c *Cache) PRHeadEpoch(owner, repo string, pr int) (head, epoch string, ok bool, err error) {
	if c == nil || c.s == nil {
		return "", "", false, nil
	}
	key := headEpochKey(owner, repo, pr)
	var m map[string]string
	if r, isRedis := c.s.(*redisStore); isRedis {
		if m, err = r.hgetall(key); err != nil {
			// The visit gates admission like the admission write does, so a
			// failed read marks the backend unhealthy for Available too.
			r.lastFailure.Store(time.Now().UnixNano())
			return "", "", false, err
		}
	} else {
		c.mu.Lock()
		if c.visits != nil {
			if v, found := c.visits.Get(key); found {
				m = map[string]string{"v": v}
			}
		}
		c.mu.Unlock()
	}
	v, ok := m["v"]
	if !ok {
		return "", "", false, nil
	}
	head, epoch, _ = strings.Cut(v, "|")
	return head, epoch, true, nil
}

// FirstVisitEpoch is the epoch of a head visit for a PR without a recorded
// visit. Such a PR may also be one whose visit was lost, and a return to an
// earlier head must not reuse the records of that head's earlier visit.
//
// With Redis it is "": a head's first visit keeps the plain head key, so the
// records written before head visits existed stay valid across an upgrade, and
// a recorded visit outlives every record keyed by it (its TTL is renewed past
// theirs). In memory, a visit can be evicted while records keyed by it are
// still held (they live in other LRUs), so after the first eviction the
// epoch names the eviction count: a first visit then differs from every visit
// recorded before the eviction, and the head is analysed afresh. Nothing
// predates the in-memory store, which starts empty on every restart.
func (c *Cache) FirstVisitEpoch() string {
	if c == nil || c.visits == nil {
		return ""
	}
	if n := c.lostVisits.Load(); n > 0 {
		return "lost" + strconv.FormatUint(n, 10)
	}
	return ""
}

// SetPRHeadEpoch records head as the PR's live head, visited in epoch. The
// error is the backend's: a visit that isn't recorded would let a later return
// to the previous head look like the same visit, so the caller must not
// analyse under it.
//
// In Redis the record's expiry is only ever extended to ttl, never shortened:
// records written under longer settings (a lowered DEDUPE_PR_REEVAL_TTL) are
// still keyed by visits it holds.
func (c *Cache) SetPRHeadEpoch(owner, repo string, pr int, head, epoch string, ttl time.Duration) error {
	if c == nil || c.s == nil {
		return nil
	}
	key := headEpochKey(owner, repo, pr)
	if r, ok := c.s.(*redisStore); ok {
		return r.hset(key, "v", head+"|"+epoch, ttl)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.visits != nil {
		c.visits.Add(key, head+"|"+epoch)
	}
	return nil
}

// TouchPRHeadEpoch renews the PR's recorded visit without changing it, so it
// outlives the records keyed by it (admission marks, outcome records, scope
// outcomes) that later events write. Like SetPRHeadEpoch it never shortens
// the expiry. Best-effort; in memory it marks the visit as recently used.
func (c *Cache) TouchPRHeadEpoch(owner, repo string, pr int, ttl time.Duration) {
	if c == nil || c.s == nil {
		return
	}
	key := headEpochKey(owner, repo, pr)
	if r, ok := c.s.(*redisStore); ok {
		r.expireLabelState(key, ttl)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.visits != nil {
		c.visits.Get(key)
	}
}

// TouchPRScopes renews the expiry of a PR's roster without changing it, pending
// de-scope markers included, so the roster lives as long as the head outcomes
// a skipped head's label is re-asserted from: an expired roster reads as
// empty, which would let a partial head look complete. Best-effort; in memory
// it marks the roster as recently used, so the LRU keeps it.
func (c *Cache) TouchPRScopes(owner, repo string, pr int, ttl time.Duration) {
	if c == nil || c.s == nil {
		return
	}
	key := rosterKey(owner, repo, pr)
	if r, ok := c.s.(*redisStore); ok {
		r.expireLabelState(key, ttl)
		return
	}
	c.touchLabelState(key)
}

// MarkPRScopeDescoping records that `scope` is being de-scoped from the PR: it
// leaves the roster for every reader, but stays as the retry state for the
// label rewrite until RemovePRScope drops it. It returns the backend error, so
// the caller can leave the scope's outcome and roster entry in place, and the
// de-scope to a later event, when the marker didn't land.
func (c *Cache) MarkPRScopeDescoping(owner, repo string, pr int, scope string, ttl time.Duration) error {
	return c.setPRScope(owner, repo, pr, scope, rosterDescoping, ttl)
}

func (c *Cache) setPRScope(owner, repo string, pr int, scope, value string, ttl time.Duration) error {
	if c == nil || c.s == nil {
		return nil
	}
	key := rosterKey(owner, repo, pr)
	if r, ok := c.s.(*redisStore); ok {
		return r.hset(key, scope, value, ttl)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.labels == nil {
		return nil
	}
	prev, _ := c.labels.Get(key)
	next := make(map[string]string, len(prev)+1)
	for k, v := range prev {
		next[k] = v
	}
	next[scope] = value
	c.labels.Add(key, next)
	return nil
}

// RemovePRScope drops `scope` from the PR roster (when the PR no longer touches
// that Kustomization), a pending de-scope marker included. Returns true if it
// was present.
func (c *Cache) RemovePRScope(owner, repo string, pr int, scope string) bool {
	if c == nil || c.s == nil {
		return false
	}
	key := rosterKey(owner, repo, pr)
	if r, ok := c.s.(*redisStore); ok {
		removed, err := r.hdelScopeOutcome(key, scope)
		if err != nil {
			slog.Default().Warn("dedupe: redis HDEL roster failed (best-effort)",
				"key", key, "scope", scope, "error", err.Error())
		}
		return removed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.labels == nil {
		return false
	}
	prev, ok := c.labels.Get(key)
	if !ok {
		return false
	}
	if _, present := prev[scope]; !present {
		return false
	}
	next := make(map[string]string, len(prev))
	for k, v := range prev {
		if k != scope {
			next[k] = v
		}
	}
	c.labels.Add(key, next)
	return true
}

// PRScopes returns the PR roster: every Kustomization scope the bridge has
// attributed this PR to, across heads. Order is unspecified. Best-effort: a
// backend read error returns an empty roster (logged); callers that must not
// mistake an unreadable roster for an empty one use ReadPRScopes.
func (c *Cache) PRScopes(owner, repo string, pr int) []string {
	scopes, err := c.ReadPRScopes(owner, repo, pr)
	if err != nil {
		slog.Default().Warn("dedupe: redis HGETALL roster failed, treating as empty (best-effort)",
			"owner", owner, "repo", repo, "pr", pr, "error", err.Error())
	}
	return scopes
}

// ReadPRScopes is PRScopes with the backend read error. Deciding that every
// known scope has reported (the gate for a flux-success label) must fail
// closed on an error: an unreadable roster is not an empty one. A scope
// being de-scoped (MarkPRScopeDescoping) is not listed.
func (c *Cache) ReadPRScopes(owner, repo string, pr int) ([]string, error) {
	if c == nil || c.s == nil {
		return nil, nil
	}
	m, err := c.readRoster(owner, repo, pr)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(m))
	for k, v := range m {
		if v != rosterDescoping {
			out = append(out, k)
		}
	}
	return out, nil
}

// ReadPRScopeState reports whether `scope` is on the PR roster (listed) or
// has a pending de-scope (descoping), with the backend read error.
func (c *Cache) ReadPRScopeState(owner, repo string, pr int, scope string) (listed, descoping bool, err error) {
	m, err := c.readRoster(owner, repo, pr)
	if err != nil {
		return false, false, err
	}
	v, ok := m[scope]
	return ok && v != rosterDescoping, ok && v == rosterDescoping, nil
}

// readRoster returns a copy of the PR roster hash: scope → entry value.
func (c *Cache) readRoster(owner, repo string, pr int) (map[string]string, error) {
	return c.readLabelState(rosterKey(owner, repo, pr))
}

// readLabelState returns a copy of a label-state map, with the backend read
// error.
func (c *Cache) readLabelState(key string) (map[string]string, error) {
	if c == nil || c.s == nil {
		return nil, nil
	}
	if r, ok := c.s.(*redisStore); ok {
		return r.hgetall(key)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.labels == nil {
		return nil, nil
	}
	prev, ok := c.labels.Get(key)
	if !ok {
		return nil, nil
	}
	m := make(map[string]string, len(prev))
	for k, v := range prev {
		m[k] = v
	}
	return m, nil
}
