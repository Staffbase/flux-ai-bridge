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

package forge

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/staffbase/flux-ai-bridge/internal/fetchcache"
	"github.com/staffbase/flux-ai-bridge/internal/metrics"
	"golang.org/x/sync/singleflight"
)

type Commenter struct {
	driver Driver
	// botLogin is the login the bridge's comments are authored by
	// (`<app-slug>[bot]`), set by ResolveIdentity. Empty until then, or
	// while the lookup fails; see appIdentity and isBridgeComment.
	botLogin atomic.Pointer[string]
	// keepHistory, when true, makes PostOrUpdateComment skip the delete-prior
	// step and just create a fresh comment. Useful for testing (you want to
	// see the sequence of analyses as a commit toggles between healthy and
	// broken) and for audit trails. Default false preserves the
	// delete-and-recreate idempotency story.
	keepHistory bool
	// instanceID scopes the comment marker; see markerFor.
	instanceID string
	// cache holds the fetchcache backing the read-heavy GitHub lookups
	// (blob content, commit metadata, listPRsForCommit). Disabled() by
	// default so any zero-value Commenter (in tests, or constructed
	// without a cache) silently degrades to "always fetch."
	cache fetchcache.Cache
	// parentWalkDepth caps walkMergeParents recursion. Autodev batches
	// regularly exceed the previous hardcoded 10; configurable so deep
	// batches don't drop PRs from the resolved set.
	parentWalkDepth int
	// prsForCommitTTL bounds how stale the PR-list-for-commit cache can
	// be. The PR NUMBERS are stable but state (open/closed) and labels
	// mutate; a short TTL trades a small staleness window for far fewer
	// API calls during autodev walks where the same parent SHAs are
	// queried repeatedly across consecutive events.
	prsForCommitTTL time.Duration
	// blobParser extracts the declared Kubernetes resource IDs from a PR
	// file's raw bytes. Injected (rather than imported) to avoid a github →
	// processor dependency. FileResourceIDs caches its OUTPUT, so the raw
	// manifest bytes never enter the fetchcache/Redis. nil → FileResourceIDs
	// errors (a misconfiguration; main.go always wires it).
	blobParser func([]byte) []string
	// commitTTL bounds the otherwise-immutable commit-parents cache so the
	// no-expiry entries don't grow unbounded in Redis across a busy branch's
	// merge-parent walks. 0 = no expiry.
	commitTTL time.Duration
	// labelSuccess / labelFailure / labelWarning are the PR label names
	// reconciled by SetPRLabels. Configurable so operators can match an existing
	// merge-gate convention; default to DefaultPRLabelSuccess /
	// DefaultPRLabelFailure / DefaultPRLabelWarning. Setting two of them to the
	// SAME string is supported (e.g. labelWarning == labelFailure to make a
	// warning block a merge gate the same way a failure does): SetPRLabels never
	// removes a name it is also adding, so colliding names don't churn.
	labelSuccess string
	labelFailure string
	labelWarning string
	// postLocks serializes PostOrUpdateComment per
	// (kustomizationNamespace, kustomizationName) scope. Two goroutines
	// processing different SHAs of the SAME Kustomization would otherwise
	// both list-and-delete before either creates — they'd each see the
	// post-list state as "no prior bridge comment" and both create,
	// leaving duplicates on the PR. Keyed on Kustomization scope rather
	// than PR because the marker is scope-keyed: distinct Kustomizations
	// posting to the same PR have distinct markers and don't race on the
	// delete step.
	//
	// Map grows once per unique (ns, name) and is never cleaned — bounded
	// by the number of Kustomizations in the cluster (typically < 1000),
	// not by event volume. Not a memory concern.
	postLocksMu sync.Mutex
	postLocks   map[string]*sync.Mutex
	// labelLocks serializes SetPRLabels per (owner, repo, PR). Two events
	// (different Kustomizations on the same PR) reconciling concurrently
	// would otherwise interleave their add/remove calls — A adds success,
	// B adds failure, A removes failure, B removes success — leaving the
	// PR with NO outcome label, while both then cache their outcome so the
	// transition-only short-circuit never re-asserts it. Serializing makes
	// each reconcile atomic per PR within this replica. Replicas are
	// serialized against each other by the PR's label lock in the shared
	// fetchcache (see SetPRLabels); this mutex keeps a replica's own
	// goroutines from contending for that lock.
	//
	// STRIPED, not per-key: unlike postLocks (bounded by the cluster's
	// Kustomization count), PR numbers grow without bound over a deployment's
	// lifetime, so a grow-only map would be a slow leak. The key hashes to
	// one of a fixed set of mutexes — constant memory; two different PRs
	// landing on the same stripe merely serialize against each other, which
	// is harmless (SetPRLabels is a handful of fast GitHub calls).
	labelLocks [64]sync.Mutex
	// prsForCommitSF coalesces concurrent FindPRsForCommit resolutions for
	// the same (owner, repo, sha). When a new source revision drops, the
	// notification-controller fires one event per Kustomization within a
	// few seconds — before any of them has populated the prs-walk cache.
	// Without coalescing, up to WEBHOOK_MAX_CONCURRENT of them each run the
	// full direct-lookup + merge-parent walk (the "thundering herd"); with
	// it, the first runs the walk and the rest wait for and reuse its
	// result. This is the dominant per-revision GitHub-call cost as the
	// bridge widens beyond a single Kustomization, so it's always on (no
	// knob): it has no downside worth tuning. It's in-process per replica;
	// the (Redis) prs-walk cache handles cross-replica + sequential reuse.
	prsForCommitSF singleflight.Group
}

// Options configures Commenter behavior. Auth lives in AuthConfig; this
// struct holds runtime knobs that don't touch credentials.
type Options struct {
	// KeepCommentHistory disables the delete-prior-marker-comments step.
	// Each analysis is posted as a new comment; the PR accumulates a trail.
	KeepCommentHistory bool
	// Cache backs the read-heavy GitHub lookups (blob content, commit
	// metadata, PRs-for-commit). Nil falls back to fetchcache.Disabled()
	// — the commenter still works but pays a fresh API call on every
	// lookup. Production deployments wire either an in-memory LRU or a
	// Redis-backed instance from cmd/main.go.
	Cache fetchcache.Cache
	// ParentWalkDepth caps the merge-parent recursion in
	// FindPRsForCommit. Default 200 (defaultParentWalkDepth) covers autodev
	// batches with up to 200 PRs merged into one dev-branch push. Bumping
	// this is cheap when
	// Cache is on (subsequent events hit cached commit metadata); raise
	// it for organizations with deeper autodev batches.
	ParentWalkDepth int
	// PRsForCommitTTL is the cache TTL for the PR-list-per-commit-SHA
	// lookup. 0 = default 5m (defaultPRsForCommitTTL). The PR NUMBERS are
	// stable; state mutates. A negative value disables caching for this
	// surface specifically (the commit-metadata + blob-refs caches stay on).
	PRsForCommitTTL time.Duration
	// BlobResourceParser extracts the declared Kubernetes resource IDs from a
	// PR file's raw bytes (main.go wires processor.ResourceIDsFromYAML). It's
	// what lets FileResourceIDs cache the small, non-sensitive ID list instead
	// of the raw manifest. Required for FileResourceIDs to function.
	BlobResourceParser func([]byte) []string
	// CommitTTL bounds the commit-parents cache. Commit metadata is immutable
	// so this only caps unbounded growth (the merge-parent walk caches every
	// ancestor it touches). Default 1h when a cache is set; negative disables
	// the bound (no expiry).
	CommitTTL time.Duration
	// PRLabelSuccess / PRLabelFailure / PRLabelWarning override the outcome
	// label names SetPRLabels reconciles. Empty → DefaultPRLabelSuccess /
	// DefaultPRLabelFailure / DefaultPRLabelWarning.
	PRLabelSuccess string
	PRLabelFailure string
	PRLabelWarning string
	// InstanceID, when set, is written into every comment marker so bridges
	// in different clusters reporting on the same repo keep separate
	// comments (see markerFor). Empty keeps the plain marker.
	InstanceID string
}

// NewCommenter constructs a Commenter on top of a forge driver.
func NewCommenter(driver Driver, opts Options) *Commenter {
	cache := opts.Cache
	if cache == nil {
		cache = fetchcache.Disabled()
	}
	depth := opts.ParentWalkDepth
	if depth <= 0 {
		depth = defaultParentWalkDepth
	}
	prsTTL := opts.PRsForCommitTTL
	if prsTTL < 0 {
		prsTTL = 0
	} else if prsTTL == 0 && opts.Cache != nil {
		// Caller provided a cache but didn't pick a TTL — apply the
		// default so they get sensible cache behavior out of the box.
		// Explicit `PRsForCommitTTL: -1` (or a negative value) disables
		// PRs-for-commit caching while leaving blob+commit caches on.
		prsTTL = defaultPRsForCommitTTL
	}
	commitTTL := opts.CommitTTL
	if commitTTL < 0 {
		commitTTL = 0
	} else if commitTTL == 0 && opts.Cache != nil {
		commitTTL = defaultCommitTTL
	}
	return &Commenter{
		driver:          driver,
		keepHistory:     opts.KeepCommentHistory,
		instanceID:      opts.InstanceID,
		cache:           cache,
		parentWalkDepth: depth,
		prsForCommitTTL: prsTTL,
		blobParser:      opts.BlobResourceParser,
		commitTTL:       commitTTL,
		labelSuccess:    cmp.Or(opts.PRLabelSuccess, DefaultPRLabelSuccess),
		labelFailure:    cmp.Or(opts.PRLabelFailure, DefaultPRLabelFailure),
		labelWarning:    cmp.Or(opts.PRLabelWarning, DefaultPRLabelWarning),
		postLocks:       make(map[string]*sync.Mutex),
	}
}

// ResolveIdentity looks up the App the bridge authenticates as (GET /app,
// with the App JWT — no extra permission needed) and remembers the login its
// comments are authored by, `<slug>[bot]`. From then on only comments by that
// login count as the bridge's own (see isBridgeComment), so another App's
// comment that copies the marker is never edited, kept or deleted as ours.
//
// Call it once at startup. On error the identity stays unknown; the caller
// logs and carries on rather than blocking startup on it. Every comment
// operation that needs the identity then retries the lookup, and fails
// (editing and deleting no comment) while it still fails; see appIdentity.
func (c *Commenter) ResolveIdentity(ctx context.Context) error {
	login, err := c.driver.Identity(ctx)
	if err != nil {
		return err
	}
	c.botLogin.Store(&login)
	return nil
}

// BotLogin returns the login the bridge's comments are authored by, or ""
// while ResolveIdentity hasn't succeeded.
func (c *Commenter) BotLogin() string {
	if p := c.botLogin.Load(); p != nil {
		return *p
	}
	return ""
}

// defaultParentWalkDepth caps the parent chain when no override is set.
// Sized for production autodev (https://github.com/Staffbase/autodev-action)
// — batches of 50+ PRs merged into a dev branch in one push are common, and at any cap
// below the actual batch size the bridge silently drops the older PRs
// from the resolved set. Sized generously at 200 so unusually deep
// batches still resolve; raising the cap is cheap with the commit-
// metadata cache wired up (each event walks at most depth-many NEW
// hops, and all already-walked ancestors are cache hits forever).
// Operators can tune via PARENT_WALK_DEPTH env if their workflow
// exceeds 200. The walk normally stops earlier, at the merge base with the
// default branch; the cap matters when that can't be determined.
const defaultParentWalkDepth = 200

// defaultPRsForCommitTTL bounds staleness on the PR-lookup caches
// (prs-for-commit + prs-walk). The PR↔commit association is immutable; the
// ONLY thing this TTL keeps fresh is each PR's mutable GitHub state
// (open/closed/merged) and labels — which change outside the Flux event
// stream, so the bridge can only learn them by re-querying.
//
// 5 minutes is the default because in the out-of-the-box config there is no
// required-label gate and no label writing, so only PR state matters — and
// per-PR-head dedup + idempotent comment delivery already cushion stale state
// (a merged PR the bridge already commented on won't be re-touched). A
// multi-minute TTL therefore cuts GitHub calls substantially on busy repos
// and clusters where many Kustomizations reconcile the same dev revision,
// while keeping merge/close detection reasonably prompt.
//
// Operators who DO use PR_REQUIRED_LABELS should LOWER this (e.g. 60s): the
// label gate decides whether to comment, and a higher TTL delays noticing a
// freshly-added label by up to the TTL.
const defaultPRsForCommitTTL = 5 * time.Minute

// defaultCommitTTL bounds the commit-parents cache. The data is immutable, so
// this is purely a growth cap: the merge-parent walk caches every ancestor it
// touches, and on a busy branch that would otherwise accumulate forever in
// Redis. 1h is far longer than an autodev batch window (the walk re-hits the
// same ancestors within minutes, so hit rate stays high) yet bounds the
// working set to roughly one hour of distinct commits.
const defaultCommitTTL = time.Hour

// appIdentity returns the App's bot login, looking it up now when the startup
// lookup failed. Without it the bridge can't tell its own marker comments from
// another App's copies, so the error stops the caller from editing or deleting
// any (the event then retries).
func (c *Commenter) appIdentity(ctx context.Context) (string, error) {
	if login := c.BotLogin(); login != "" {
		return login, nil
	}
	if err := c.ResolveIdentity(ctx); err != nil {
		return "", fmt.Errorf("GitHub App identity unknown, so the bridge's comments can't be recognised: %w", err)
	}
	return c.BotLogin(), nil
}

// repoKey builds a fetch-cache key: `<prefix>:<owner>/<repo>[/<part>...]`.
func repoKey(prefix, owner, repo string, parts ...string) string {
	return prefix + ":" + strings.Join(append([]string{owner, repo}, parts...), "/")
}

// cachedJSON returns the value cached under key, or runs fetch and caches its
// result for ttl (0 = no expiry). A cached entry that doesn't decode, or that
// valid (when set) rejects, counts as a miss and is fetched again rather than
// wedging the lookup. metric is the fetch-cache metric label. A fetch error
// is returned as it is and nothing is cached.
func cachedJSON[T any](ctx context.Context, cache fetchcache.Cache, key, metric string, ttl time.Duration, valid func(T) bool, fetch func() (T, error)) (T, error) {
	if data, hit := cache.Get(ctx, key); hit {
		var v T
		if err := json.Unmarshal(data, &v); err == nil && (valid == nil || valid(v)) {
			metrics.FetchCacheHits.WithLabelValues(metric).Inc()
			return v, nil
		}
	}
	metrics.FetchCacheMisses.WithLabelValues(metric).Inc()
	v, err := fetch()
	if err != nil {
		return v, err
	}
	if encoded, err := json.Marshal(v); err == nil {
		cache.Put(ctx, key, encoded, ttl)
	}
	return v, nil
}

// cachedString is cachedJSON for a value stored as raw bytes. An empty value
// is returned but not cached, so the next call fetches again.
func (c *Commenter) cachedString(ctx context.Context, key, metric string, ttl time.Duration, fetch func() (string, error)) (string, error) {
	if data, hit := c.cache.Get(ctx, key); hit {
		metrics.FetchCacheHits.WithLabelValues(metric).Inc()
		return string(data), nil
	}
	metrics.FetchCacheMisses.WithLabelValues(metric).Inc()
	v, err := fetch()
	if err == nil && v != "" {
		c.cache.Put(ctx, key, []byte(v), ttl)
	}
	return v, err
}
