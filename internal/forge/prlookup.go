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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/staffbase/flux-ai-bridge/internal/metrics"
)

// FindPRsForCommit returns every pull request the bridge should comment on
// for a given commit SHA. Two layers:
//
//  1. Direct: GET /commits/{sha}/pulls — finds PRs whose head branch contains
//     the SHA (covers fast-forward merges + still-open feature branches).
//  2. Parent walk: if the commit is a merge commit with N parents,
//     parents[1..N-1] are the "merged-in" branch tips. We probe
//     each via the same /commits/.../pulls endpoint to find the open PR.
//     Then we recurse along parents[0] up to c.parentWalkDepth so a single
//     autodev batch (sequential merge commits) reveals every involved PR,
//     stopping early at the merge base with the default branch (history
//     already merged there only yields merged PRs).
//
// This is required for workflows where a CI action merges PRs into a
// non-default branch (autodev-action style,
// https://github.com/Staffbase/autodev-action): the merge commit
// itself doesn't appear on any PR's head, so the direct API returns empty
// even though there's clearly an open PR to comment on.
func (c *Commenter) FindPRsForCommit(ctx context.Context, owner, repo, sha string) ([]PRInfo, error) {
	if sha == "" {
		return nil, nil
	}
	// Whole-resolution cache, keyed only by (owner, repo, sha) — the result
	// doesn't depend on the Kustomization, so every event for the same source
	// revision (all Kustomizations, all re-fires) shares one entry. This sits
	// ABOVE the per-commit listPRsForCommit/getCommitParents caches: a hit
	// skips the entire direct-lookup + parent-walk traversal. It also survives
	// in-memory LRU pressure better than the dozens of per-commit entries a
	// deep walk produces (one durable key vs many evictable ones), which
	// matters when the bridge tracks many Kustomizations off one busy branch.
	// Same short TTL as the PR-lookup cache (the result carries mutable PR
	// state/labels), including the empty case (negative cache).
	cacheKey := repoKey("prs-walk", owner, repo, sha)
	if cached, hit := c.cachedPRsForCommit(ctx, cacheKey); hit {
		metrics.FetchCacheHits.WithLabelValues("prs_walk").Inc()
		return cached, nil
	}
	// Coalesce the cache-miss path: a burst of concurrent events for the same
	// revision (all Kustomizations on a new push) collapses to ONE walk
	// instead of one per event. The leader resolves + warms the cache; the
	// waiters block on it and reuse the result. On error we Forget the key so
	// a transient failure doesn't get pinned onto callers arriving moments
	// later — the next event re-attempts immediately rather than waiting a
	// reconcile cycle. (singleflight already drops the entry once the leader
	// returns; Forget only matters for the tiny window between failure and
	// return, but it makes the "flaky failure" recovery deterministic.)
	//
	// The walk runs under the leader's context. Each waiter stops waiting
	// when its own context ends, and a waiter whose leader was cancelled
	// (its pipeline deadline) retries instead of failing with the leader's
	// cancellation while it still has time of its own.
	for attempt := 1; ; attempt++ {
		v, shared, led, err := c.findPRsForCommitShared(ctx, owner, repo, sha, cacheKey)
		if err != nil && !led && ctx.Err() == nil && attempt < maxCoalescedAttempts &&
			(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			continue
		}
		if err != nil {
			return nil, err
		}
		// shared is true for every caller of a coalesced batch, INCLUDING the
		// leader that actually walked — so this slightly over-counts (by the one
		// leader per batch). That's an acceptable imprecision for a trend metric;
		// the precise "real walks" figure is the prs_walk miss counter above.
		if shared {
			metrics.PRsForCommitCoalesced.Inc()
		}
		return v, nil
	}
}

// maxCoalescedAttempts bounds how often a waiter re-joins (or starts) a
// resolution after the one it waited on was cancelled.
const maxCoalescedAttempts = 3

// findPRsForCommitShared runs or joins the single-flight resolution for
// cacheKey. led reports whether this caller ran the walk itself. A caller
// whose context ends stops waiting and returns its own context error.
func (c *Commenter) findPRsForCommitShared(ctx context.Context, owner, repo, sha, cacheKey string) (prs []PRInfo, shared, led bool, err error) {
	ch := c.prsForCommitSF.DoChan(cacheKey, func() (any, error) {
		led = true
		// Double-checked read: a leader that just finished may have warmed
		// the cache and had its single-flight entry cleared before this
		// goroutine arrived. Re-reading here avoids a redundant walk in that
		// narrow window (and is what keeps misses ≈ real walks).
		if cached, hit := c.cachedPRsForCommit(ctx, cacheKey); hit {
			metrics.FetchCacheHits.WithLabelValues("prs_walk").Inc()
			return cached, nil
		}
		// Reached the real resolution: this is a genuine cache miss / walk.
		// Recorded here (leader only) so the miss count tracks actual GitHub
		// work, not the waiters that coalesce onto it.
		metrics.FetchCacheMisses.WithLabelValues("prs_walk").Inc()
		var obs observedAt
		result, complete, err := c.resolvePRsForCommit(ctx, owner, repo, sha, &obs)
		if err != nil {
			c.prsForCommitSF.Forget(cacheKey)
			return nil, err
		}
		if !complete {
			// The walk failed after the direct lookup found PRs: serve those,
			// but don't cache the incomplete set, so the next event walks
			// again.
			c.prsForCommitSF.Forget(cacheKey)
			return result, nil
		}
		// The result is as old as the oldest per-commit lookup it reused, so
		// it expires with that one: re-caching it for a full TTL would serve
		// PR state up to twice the TTL old.
		if ttl := obs.remaining(c.prsForCommitTTL); ttl > 0 {
			if encoded, mErr := json.Marshal(result); mErr == nil {
				c.cache.Put(ctx, cacheKey, encoded, ttl)
			}
		}
		return result, nil
	})
	select {
	case <-ctx.Done():
		return nil, false, false, ctx.Err()
	case r := <-ch:
		if r.Err != nil {
			return nil, r.Shared, led, r.Err
		}
		return r.Val.([]PRInfo), r.Shared, led, nil
	}
}

// cachedPRsForCommit reads and decodes the whole-resolution prs-walk cache
// entry. Returns (nil, false) when caching is off, the key is absent, or the
// stored bytes don't decode. Factored out so FindPRsForCommit can check the
// cache both before and inside the single-flight critical section without
// duplicating the decode.
func (c *Commenter) cachedPRsForCommit(ctx context.Context, cacheKey string) ([]PRInfo, bool) {
	if c.prsForCommitTTL <= 0 {
		return nil, false
	}
	data, hit := c.cache.Get(ctx, cacheKey)
	if !hit {
		return nil, false
	}
	var cached []PRInfo
	if err := json.Unmarshal(data, &cached); err != nil {
		return nil, false
	}
	return cached, true
}

// resolvePRsForCommit is the uncached direct-lookup + merge-parent-walk
// resolution behind FindPRsForCommit's result cache.
//
// The walk runs even when the direct lookup finds PRs: a deployed branch can
// itself be the head of an open PR (a promotion PR from the dev branch), and
// stopping at that PR would hide the PRs merged into the branch. For a
// non-merge commit the walk ends after one (cached) commit lookup.
//
// The walk only adds PRs. When it fails after the direct lookup found some,
// those (plus any the walk found before failing) are returned with complete
// false instead of the error: they are this commit's own PRs, and failing the
// lookup would leave them without a comment until the walk recovers. Without
// direct matches the walk's error is returned.
//
// Finally, open PRs whose head commit isn't part of sha are dropped (see
// keepDeployedHeads).
func (c *Commenter) resolvePRsForCommit(ctx context.Context, owner, repo, sha string, obs *observedAt) (prs []PRInfo, complete bool, err error) {
	direct, err := c.listPRsForCommit(ctx, owner, repo, sha, obs)
	if err != nil {
		return nil, false, err
	}
	complete = true
	onRevision := map[string]struct{}{strings.ToLower(sha): {}}
	walked, err := c.walkMergeParents(ctx, owner, repo, sha, obs, onRevision)
	if err != nil {
		if len(direct) == 0 {
			return nil, false, err
		}
		slog.Default().Warn("parent walk failed; using the commit's direct PR matches",
			"owner", owner, "repo", repo, "sha", sha, "prs", len(direct), "error", err.Error())
		complete = false
	}
	seen := make(map[int]struct{}, len(direct))
	for _, pr := range direct {
		seen[pr.Number] = struct{}{}
	}
	out := direct
	for _, pr := range walked {
		if _, dup := seen[pr.Number]; !dup {
			seen[pr.Number] = struct{}{}
			out = append(out, pr)
		}
	}
	out, checked, err := c.keepDeployedHeads(ctx, owner, repo, sha, out, onRevision)
	if err != nil {
		return nil, false, err
	}
	return out, complete && checked, nil
}

// keepDeployedHeads drops the open PRs whose head commit isn't part of sha,
// the revision being deployed. GitHub's commit-to-PR lookup returns every PR
// whose head contains a commit, so a stacked PR (one based on another PR's
// branch) comes back with its parent's merged tip, and so does a PR pushed
// past the commit that was deployed. Their changed files are not on the
// cluster, so judging them at sha would report on code that isn't deployed.
//
// onRevision holds commits the resolution already knows are part of sha (sha
// itself and the commits the parent walk visited), which settles the usual
// case, a PR found through its own merged head, without a call. Any other
// head costs one compare call (cached by headInRevision). Merged and closed
// PRs, and PRs without a head, are kept as they are: there's nothing of
// theirs left to deploy, or nothing to check.
//
// A compare that fails for another reason than a rate limit drops the PR
// for this lookup (fail-closed, like an unreadable file list) and reports
// checked false, so the result isn't cached and the next event checks again.
// A rate limit or the lookup's own cancellation fails the lookup.
func (c *Commenter) keepDeployedHeads(ctx context.Context, owner, repo, sha string, prs []PRInfo, onRevision map[string]struct{}) (kept []PRInfo, checked bool, err error) {
	checked = true
	kept = make([]PRInfo, 0, len(prs))
	for _, pr := range prs {
		if pr.Merged || pr.State != "open" || pr.HeadSHA == "" {
			kept = append(kept, pr)
			continue
		}
		if _, ok := onRevision[strings.ToLower(pr.HeadSHA)]; ok {
			kept = append(kept, pr)
			continue
		}
		in, err := c.headInRevision(ctx, owner, repo, pr.HeadSHA, sha)
		if err != nil {
			// A cancelled lookup fails too: waiters on the shared resolution
			// retry on an error, but would take a list without the PR as final.
			if IsRateLimit(err) || ctx.Err() != nil {
				return nil, false, err
			}
			slog.Default().Warn("skipping PR: can't tell whether its head is part of the deployed revision",
				"owner", owner, "repo", repo, "pr", pr.Number, "head_sha", pr.HeadSHA, "sha", sha, "error", err.Error())
			checked = false
			continue
		}
		if !in {
			slog.Default().Debug("skipping PR: its head is not part of the deployed revision (a stacked PR, or a push not deployed yet)",
				"owner", owner, "repo", repo, "pr", pr.Number, "head_sha", pr.HeadSHA, "sha", sha)
			metrics.PRsSkipped.WithLabelValues("head_not_deployed").Inc()
			continue
		}
		kept = append(kept, pr)
	}
	return kept, checked, nil
}

// headInRevision reports whether head is part of revision's history (an
// ancestor of it, or the same commit), from one compare call. Both commits
// are immutable, so the answer is cached with the commit TTL.
func (c *Commenter) headInRevision(ctx context.Context, owner, repo, head, revision string) (bool, error) {
	cacheKey := repoKey("head-in-rev", owner, repo, strings.ToLower(head), strings.ToLower(revision))
	val, err := c.cachedString(ctx, cacheKey, "head_in_rev", c.commitTTL, func() (string, error) {
		in, err := c.driver.IsAncestor(ctx, owner, repo, head, revision)
		if err != nil {
			return "", fmt.Errorf("compare %s...%s: %w", head, revision, err)
		}
		if in {
			return "1", nil
		}
		return "0", nil
	})
	return val == "1", err
}

// observedAt tracks when the oldest PR lookup a resolution used was fetched
// from GitHub, cached or not.
type observedAt struct{ oldest time.Time }

func (o *observedAt) add(t time.Time) {
	if o.oldest.IsZero() || t.Before(o.oldest) {
		o.oldest = t
	}
}

// remaining is what is left of ttl for data observed at o.oldest; ttl itself
// when nothing was observed.
func (o *observedAt) remaining(ttl time.Duration) time.Duration {
	if o.oldest.IsZero() {
		return ttl
	}
	return ttl - time.Since(o.oldest)
}

// prsForCommitEntry is the cached form of one commit's PR lookup. At is when
// it was fetched from GitHub; a result built from it must not outlive it.
type prsForCommitEntry struct {
	At  time.Time `json:"at"`
	PRs []PRInfo  `json:"prs"`
}

func (c *Commenter) listPRsForCommit(ctx context.Context, owner, repo, sha string, obs *observedAt) ([]PRInfo, error) {
	// Cache lookup before the API call. The PR NUMBERS a commit belongs
	// to are stable, but state (open/closed/merged) + labels can mutate,
	// so the cache uses a short TTL (default 5m) — long enough to
	// amortize the dozens of repeated lookups autodev does across one
	// batch window, short enough that operators don't see noticeably
	// stale state in normal flows.
	// The "2" marks entries that carry their fetch time: a new prefix, not a
	// format change under the old one, so replicas on either version during a
	// rollout don't keep overwriting each other's entries.
	cacheKey := repoKey("prs-for-commit2", owner, repo, sha)
	if c.prsForCommitTTL > 0 {
		if data, hit := c.cache.Get(ctx, cacheKey); hit {
			var cached prsForCommitEntry
			if err := json.Unmarshal(data, &cached); err == nil && !cached.At.IsZero() {
				metrics.FetchCacheHits.WithLabelValues("prs_for_commit").Inc()
				obs.add(cached.At)
				return cached.PRs, nil
			}
		}
		metrics.FetchCacheMisses.WithLabelValues("prs_for_commit").Inc()
	}
	fetchedAt := time.Now()
	out, err := c.driver.ListPRsForCommit(ctx, owner, repo, sha)
	if err != nil {
		return nil, fmt.Errorf("list pull requests with commit: %w", err)
	}
	if c.prsForCommitTTL > 0 {
		// Cache the result — INCLUDING the empty case. The direct lookup of a
		// dev-branch merge commit (the top of FindPRsForCommit) is always
		// empty (merge commits aren't a PR head), so without negative caching
		// every event for every Kustomization re-queries the same SHA and
		// burns the GitHub rate limit — on a busy repo with many
		// Kustomizations reconciling the same revision this dominates the
		// call budget. The TTL (default 5m) bounds the one case where empty
		// could legitimately flip to non-empty (a PR opened against the
		// commit); merge-commit empties never flip at all.
		if encoded, err := json.Marshal(prsForCommitEntry{At: fetchedAt, PRs: out}); err == nil {
			c.cache.Put(ctx, cacheKey, encoded, c.prsForCommitTTL)
		}
	}
	obs.add(fetchedAt)
	return out, nil
}

// walkMergeParents walks back from sha along parents[0] (the "into" branch
// history), probing parents[1..] of each merge commit for associated PRs.
// Stops at a non-merge commit (no PRs to find further back), at the merge
// base with the default branch, or at the depth cap.
//
// The merge-base stop matters when the default branch itself uses merge
// commits: an autodev dev branch is the default branch's tip plus one merge
// per labeled PR, and without the stop the walk would continue through the
// default branch's own merge history up to the depth cap. Everything there
// is already merged — GitHub resolves those tips to merged PRs, which the
// processor drops — so stopping loses nothing. It is looked up lazily, only
// once the chain reaches a second merge commit, and when it can't be
// determined the walk runs to the depth cap as before.
//
// Caching: each commit's parents are looked up once and reused across
// every subsequent event that walks the same chain — critical for
// autodev where consecutive dev-branch advances re-walk the same
// ancestors. Commit metadata is truly immutable; the entries' TTL
// (COMMIT_TTL, default 1h) only bounds the cache's growth.
//
// Every parent the walk reads is part of sha's history; each is added to
// onRevision, so keepDeployedHeads can confirm a PR whose head is one of them
// without a call.
func (c *Commenter) walkMergeParents(ctx context.Context, owner, repo, sha string, obs *observedAt, onRevision map[string]struct{}) ([]PRInfo, error) {
	seen := map[int]struct{}{}
	var out []PRInfo
	current := sha
	mergeBase, mergeBaseKnown := "", false
	for i := 0; i < c.parentWalkDepth; i++ {
		parents, err := c.getCommitParents(ctx, owner, repo, current)
		if err != nil {
			return out, fmt.Errorf("get commit %s: %w", current, err)
		}
		for _, parent := range parents {
			onRevision[strings.ToLower(parent)] = struct{}{}
		}
		if len(parents) < 2 {
			return out, nil
		}
		if i > 0 {
			if !mergeBaseKnown {
				mergeBase, mergeBaseKnown = c.defaultBranchMergeBase(ctx, owner, repo, sha), true
			}
			// sha itself on the default branch (merge base == sha): every
			// ancestor is too.
			if mergeBase != "" && (current == mergeBase || mergeBase == sha) {
				return out, nil
			}
		}
		for _, headSHA := range parents[1:] {
			if headSHA == "" {
				continue
			}
			prs, err := c.listPRsForCommit(ctx, owner, repo, headSHA, obs)
			if err != nil {
				return out, err
			}
			for _, pr := range prs {
				if _, dup := seen[pr.Number]; dup {
					continue
				}
				seen[pr.Number] = struct{}{}
				out = append(out, pr)
			}
		}
		current = parents[0]
		if current == "" {
			return out, nil
		}
	}
	return out, nil
}

// defaultBranchMergeBase returns the merge base of sha and the repository's
// default branch, or "" when it can't be determined (unrelated histories, an
// API error) — the walk then runs without the stop. Cached per sha with the
// commit TTL: as the default branch advances the true merge base can only
// move closer to sha, so a cached older one makes the walk a few hops longer,
// never shorter.
func (c *Commenter) defaultBranchMergeBase(ctx context.Context, owner, repo, sha string) string {
	// Failures are logged and give "", which isn't cached: the next walk asks
	// again.
	base, _ := c.cachedString(ctx, repoKey("merge-base", owner, repo, sha), "merge_base", c.commitTTL, func() (string, error) {
		branch, err := c.defaultBranch(ctx, owner, repo)
		if err != nil {
			slog.Default().Debug("parent walk: default branch unknown; walking without a merge-base stop",
				"owner", owner, "repo", repo, "error", err.Error())
			return "", nil
		}
		base, err := c.driver.MergeBase(ctx, owner, repo, branch, sha)
		if err != nil {
			slog.Default().Debug("parent walk: no merge base with the default branch; walking without a stop",
				"owner", owner, "repo", repo, "branch", branch, "sha", sha, "error", err.Error())
			return "", nil
		}
		return base, nil
	})
	return base
}

// defaultBranch returns the repository's default branch name, cached with the
// commit TTL (it changes rarely, and a stale name only weakens the walk stop).
func (c *Commenter) defaultBranch(ctx context.Context, owner, repo string) (string, error) {
	return c.cachedString(ctx, repoKey("default-branch", owner, repo), "default_branch", c.commitTTL, func() (string, error) {
		branch, err := c.driver.DefaultBranch(ctx, owner, repo)
		if err != nil {
			return "", err
		}
		if branch == "" {
			return "", errors.New("repository reports no default branch")
		}
		return branch, nil
	})
}

// getCommitParents returns the SHAs of the given commit's parents (in
// order — parents[0] is the "into" branch tip, parents[1..] are merged-in
// branch tips for merge commits). Goes through the fetchcache:
// commit-metadata is immutable so cache hits are always safe; entries carry
// a coarse TTL (commitTTL) only to bound unbounded growth, not for freshness.
//
// On cache miss we hit `GET /repos/{owner}/{repo}/commits/{sha}` and
// cache the parents. Errors propagate to the caller — caching is
// best-effort, and a transient cache failure shouldn't be confused with
// a real GitHub failure.
func (c *Commenter) getCommitParents(ctx context.Context, owner, repo, sha string) ([]string, error) {
	// Immutable data, but TTL-bounded so the walk's ancestors don't
	// accumulate forever in Redis (see commitTTL / defaultCommitTTL).
	return cachedJSON(ctx, c.cache, repoKey("commit", owner, repo, sha), "commit", c.commitTTL, nil, func() ([]string, error) {
		return c.driver.CommitParents(ctx, owner, repo, sha)
	})
}
