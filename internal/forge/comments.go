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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/staffbase/flux-ai-bridge/internal/lifecycle"
	"github.com/staffbase/flux-ai-bridge/internal/markdown"
	"github.com/staffbase/flux-ai-bridge/internal/metrics"
)

const (
	// commentMarkerPrefix is the leading token shared by every flux-ai-bridge
	// comment. Bridge comments are now scoped per Kustomization
	// (`<!-- flux-ai-bridge:<namespace>/<name> -->`) so a PR that touches
	// multiple Kustomizations gets one sticky comment per Kustomization
	// instead of having later analyses delete earlier ones. Comment matching
	// is done on the FULL scoped marker (strings.Contains against
	// commentMarkerFor's output), so legacy unscoped comments
	// (`<!-- flux-ai-bridge -->`) posted by previous bridge versions are
	// deliberately left untouched — preserved like any other non-matching
	// comment (pinned by TestPostOrUpdateComment_PreservesOtherKustomizationMarkers).
	commentMarkerPrefix = "<!-- flux-ai-bridge"
)

// commentMarkerFor returns the marker for a specific Kustomization. Empty
// namespace+name (callers that haven't migrated yet) fall back to the
// legacy unscoped marker — kept only so the constant is reachable from a
// single helper.
func commentMarkerFor(namespace, name string) string {
	if namespace == "" && name == "" {
		return commentMarkerPrefix + " -->"
	}
	return commentMarkerPrefix + ":" + namespace + "/" + name + " -->"
}

// markerFor returns the hidden marker that identifies this bridge's comment
// for a Kustomization. With an instance ID it names the instance as well
// (`<!-- flux-ai-bridge@<instance>:<ns>/<name> -->`), so bridges in different
// clusters that report on the same repo — and may well have a same-named
// Kustomization — never claim, swap or delete each other's comments.
func (c *Commenter) markerFor(namespace, name string) string {
	if c.instanceID == "" {
		return commentMarkerFor(namespace, name)
	}
	return commentMarkerPrefix + "@" + c.instanceID + ":" + namespace + "/" + name + " -->"
}

// keyMarkerPrefix opens the hidden stability-key marker embedded in every
// delivered comment (`<!-- flux-ai-bridge-key:<sha256-hex> -->`). It lets a
// cold cache recover the key the comment was posted under — see
// PostOrUpdateCommentKeyed.
const keyMarkerPrefix = "<!-- flux-ai-bridge-key:"

// commentKeyOf extracts the embedded stability hash from a comment body, or
// "" when absent (legacy comments posted before the marker existed, or
// foreign content).
func commentKeyOf(body string) string {
	start := strings.Index(body, keyMarkerPrefix)
	if start < 0 {
		return ""
	}
	rest := body[start+len(keyMarkerPrefix):]
	end := strings.Index(rest, " -->")
	if end < 0 {
		return ""
	}
	return rest[:end]
}

// lockForScope returns the per-(namespace, name) mutex used to serialize
// PostOrUpdateComment. Lazily initialized so we don't pre-allocate a mutex
// for every theoretical Kustomization scope.
func (c *Commenter) lockForScope(namespace, name string) *sync.Mutex {
	key := namespace + "/" + name
	c.postLocksMu.Lock()
	defer c.postLocksMu.Unlock()
	m, ok := c.postLocks[key]
	if !ok {
		m = &sync.Mutex{}
		c.postLocks[key] = m
	}
	return m
}

// PostOrUpdateComment delivers the bridge's analysis to a PR. The comment is
// scoped per Kustomization via the (namespace, name) pair: the marker becomes
// `<!-- flux-ai-bridge:<ns>/<name> -->`, and the delete-prior step only
// removes comments carrying the SAME scoped marker. A PR that touches three
// Kustomizations therefore gets three sticky comments, one per Kustomization,
// each independently refreshed.
//
// Legacy unscoped comments (`<!-- flux-ai-bridge -->`) posted by earlier
// bridge versions are NOT touched here — they belonged to no specific
// Kustomization, so we can't safely attribute and replace them. Operators
// upgrading can delete them by hand once.
//
// When keepHistory is true the delete-prior step is skipped entirely and
// every analysis is posted as a fresh comment. The PR ends up with a trail
// of comments — useful when iterating on a workload that toggles between
// healthy and broken across commits, because the chronological sequence is
// preserved on the PR.
func (c *Commenter) PostOrUpdateComment(ctx context.Context, owner, repo, kustomizationNamespace, kustomizationName string, prNumber int, body string) error {
	return c.PostOrUpdateCommentKeyed(ctx, owner, repo, kustomizationNamespace, kustomizationName, prNumber, body, body)
}

// PostOrUpdateCommentKeyed is PostOrUpdateComment with an explicit STABILITY
// KEY: the skip-if-unchanged decision hashes stabilityKey instead of the full
// body. The processor passes the deterministic kstatus portion as the key, so
// an LLM that re-words an identical cluster state on every re-eval doesn't
// cause a delete+recreate swap (notification churn, and pre-create-first a
// visible no-comment gap) — the existing comment, whose prose is still valid
// for the unchanged state, stays put. A real state change alters the key and
// swaps as before. PostOrUpdateComment passes the body as its own key,
// preserving exact-body semantics for callers without a deterministic core.
func (c *Commenter) PostOrUpdateCommentKeyed(ctx context.Context, owner, repo, kustomizationNamespace, kustomizationName string, prNumber int, body, stabilityKey string) error {
	// Serialize concurrent posts for the same Kustomization scope. Without
	// this, two goroutines processing different SHAs of the same Kustomization
	// can both pass the list-then-delete step before either creates, leaving
	// duplicate comments on the PR. See postLocks docstring on Commenter.
	lock := c.lockForScope(kustomizationNamespace, kustomizationName)
	lock.Lock()
	defer lock.Unlock()
	marker := c.markerFor(kustomizationNamespace, kustomizationName)
	hash := bodyHash(marker + "\n" + stabilityKey)
	// The stability hash is ALSO embedded in the comment as a hidden marker:
	// the cache is the fast path, but it can be lost (restart without
	// persistence, or deliberately cleared after a post-create delete
	// failure) — and the key is not recoverable from the rendered body (the
	// LLM prose isn't part of it). Without the embedded copy, a cold cache
	// re-worded-but-same-state post would swap the comment, defeating the
	// stability-key contract exactly when the cache can't vouch. The slow
	// path reads it back via commentKeyOf.
	commentBody := truncateComment(marker + "\n" + keyMarkerPrefix + hash + " -->\n" + body)

	if c.keepHistory {
		// History mode: always append a fresh comment, never edit or delete,
		// so the PR keeps the full chronological trail of analyses.
		if _, err := c.driver.CreateComment(ctx, owner, repo, prNumber, commentBody); err != nil {
			return fmt.Errorf("create comment: %w", err)
		}
		return nil
	}

	cacheKey := lastCommentCacheKey(owner, repo, prNumber, kustomizationNamespace, kustomizationName)
	// The mutex above serializes this replica only. Another replica posting a
	// different head of the same PR for the same scope would read the same
	// record, and both swaps would delete the same predecessor, so one new
	// comment would never be swept. The cross-replica lock makes the second
	// replica wait and then swap the first one's comment.
	ctx, unlock, err := c.lockCommentRecord(ctx, cacheKey)
	if err != nil {
		return err
	}
	defer unlock()

	// Fast path: skip-if-unchanged. We remember the comment we last delivered
	// for this (PR, scope) AND the hash of its body. If the new body hashes
	// identically and the comment still exists, the comment on the PR is
	// already correct — do nothing. One GitHub read, no write, no
	// notification, no churn. A comment deleted on the PR meanwhile is posted
	// again by the swap below (its delete of the old ID tolerates the 404).
	if cached, hit := c.cache.Get(ctx, cacheKey); hit {
		metrics.FetchCacheHits.WithLabelValues("last_comment").Inc()
		var lc lastComment
		if err := json.Unmarshal(cached, &lc); err == nil && lc.ID != 0 {
			if lc.Hash == hash && !c.commentDeleted(ctx, owner, repo, prNumber, lc.ID) {
				slog.Default().Debug("PR comment unchanged; skipping repost",
					"owner", owner, "repo", repo, "pr", prNumber,
					"scope", kustomizationNamespace+"/"+kustomizationName)
				return nil
			}
			// Body changed (or its comment was deleted): post the FRESH comment
			// FIRST, then delete the prior one by its cached ID. Create-before-delete closes the gap
			// where a crash or pod termination between the two calls (observed
			// during a rolling deploy: the admission mark was already
			// committed, so nothing re-posted until the next re-eval window)
			// left the PR with NO comment while its labels still asserted a
			// verdict — the worst case is now a duplicate (when the delete
			// below fails, or the process dies before it), swept by the next
			// post for this scope, instead of a missing comment. Recreating
			// (rather than editing in place) gives the reviewer a notification
			// and a new timestamp for the updated verdict — GitHub sends
			// nothing on an edit. This skips the paginated ListComments on the
			// hot path.
			//
			// The new comment is recorded only once its predecessor is gone
			// (createComment clears the record first): a crash in between
			// leaves the cache cold, so the next post lists the comments and
			// sweeps the leftover instead of trusting a record that says the
			// swap finished.
			newID, cerr := c.createComment(ctx, owner, repo, prNumber, commentBody, cacheKey)
			if cerr != nil {
				// The old comment is untouched and the cache cold — the next
				// event lists the comments and retries the swap.
				return cerr
			}
			cctx, cancel := cleanupContext(ctx)
			defer cancel()
			if derr := c.deleteComment(cctx, owner, repo, lc.ID); derr != nil {
				// The fresh comment is live, but its prior version is now an
				// orphan. Leave the cache cold so the NEXT post takes the slow
				// path and its list-based sweep removes the leftover — with
				// the cache hot, an unchanged stability key would
				// short-circuit forever and the duplicate would never be
				// cleaned.
				slog.Default().Warn("prior PR comment delete failed; cache left cold so the next post sweeps the duplicate",
					"owner", owner, "repo", repo, "pr", prNumber, "comment_id", lc.ID, "error", derr.Error())
				return nil
			}
			c.recordComment(cctx, cacheKey, newID, hash)
			return nil
		}
	} else {
		metrics.FetchCacheMisses.WithLabelValues("last_comment").Inc()
	}

	// Slow path: no usable cache. List the PR's comments and find ours by
	// marker. If the newest one already matches the desired body the comment
	// is current — skip (and clean up any older duplicates). Otherwise delete
	// every matching comment and post a fresh one. Duplicates only arise from
	// cross-replica races or the legacy era; steady state has exactly one.
	mine, err := c.listScopedComments(ctx, owner, repo, prNumber, marker)
	if err != nil {
		return err
	}

	if len(mine) == 0 {
		newID, err := c.createComment(ctx, owner, repo, prNumber, commentBody, cacheKey)
		if err != nil {
			return err
		}
		c.recordComment(ctx, cacheKey, newID, hash)
		return nil
	}

	// Newest = highest ID (GitHub issue-comment IDs are monotonic).
	keep := mine[0]
	for _, cm := range mine[1:] {
		if cm.ID > keep.ID {
			keep = cm
		}
	}

	if keep.Body == commentBody || commentKeyOf(keep.Body) == hash {
		// Already correct — the cache was merely cold. The first clause
		// matches byte-identical bodies; the second recovers the stability
		// key from the comment's own hidden marker, so an unchanged STATE
		// with re-worded LLM prose doesn't swap (the existing prose still
		// describes this exact state). Delete older duplicates, record the
		// kept comment, and skip the recreate. A failed duplicate delete is
		// tolerated like the swap's below — the verdict is live, and failing
		// the delivery would re-run the analysis to clean a leftover — but
		// the cache stays cold so the next post re-sweeps.
		var older []int64
		for _, cm := range mine {
			if cm.ID != keep.ID {
				older = append(older, cm.ID)
			}
		}
		if c.sweepComments(ctx, owner, repo, prNumber, older,
			"duplicate PR comment delete failed; cache left cold so the next post re-sweeps") {
			c.cache.Put(ctx, cacheKey, encodeLastComment(keep.ID, hash), 0)
		}
		return nil
	}

	// Changed: post the fresh comment FIRST (create-before-delete — same
	// missing-comment rationale as the fast path), then delete every prior
	// marker comment. Delete failures after the create are TOLERATED, exactly
	// like the fast path: the verdict comment is already live, so failing the
	// delivery would abort label reconciliation and roll back the admission
	// mark — re-running the whole analysis (LLM included) just to clean a
	// duplicate. Instead: leave the cache cold so the next post re-enters this
	// sweep, warn, and report success. As on the fast path, the new comment
	// is recorded only after every prior one is gone.
	newID, err := c.createComment(ctx, owner, repo, prNumber, commentBody, cacheKey)
	if err != nil {
		return err
	}
	cctx, cancel := cleanupContext(ctx)
	defer cancel()
	prior := make([]int64, 0, len(mine))
	for _, cm := range mine {
		prior = append(prior, cm.ID)
	}
	if c.sweepComments(cctx, owner, repo, prNumber, prior,
		"prior PR comment delete failed during sweep; cache left cold so the next post re-sweeps") {
		c.recordComment(cctx, cacheKey, newID, hash)
	}
	return nil
}

// CommentCurrent reports whether the comment last delivered for (PR, scope)
// was posted under the SAME stability key — i.e. the cluster state the
// processor is about to describe is the one already on the PR. A miss (cold
// cache, never posted, evicted) reports false and the caller proceeds with
// the full pipeline. A matching record costs one GitHub read per PR: the
// comment may have been deleted on the PR since, and a record alone would
// then keep the verdict label without its comment until the state changes.
// The processor uses this BEFORE the LLM call so an unchanged state skips the
// paid round-trip, not just the repost.
func (c *Commenter) CommentCurrent(ctx context.Context, owner, repo, kustomizationNamespace, kustomizationName string, prNumber int, stabilityKey string) bool {
	if c.keepHistory {
		return false // history mode always appends; nothing is "current"
	}
	cacheKey := lastCommentCacheKey(owner, repo, prNumber, kustomizationNamespace, kustomizationName)
	cached, hit := c.cache.Get(ctx, cacheKey)
	if !hit {
		return false
	}
	var lc lastComment
	if err := json.Unmarshal(cached, &lc); err != nil || lc.ID == 0 {
		return false
	}
	marker := c.markerFor(kustomizationNamespace, kustomizationName)
	if lc.Hash != bodyHash(marker+"\n"+stabilityKey) {
		return false
	}
	if c.commentDeleted(ctx, owner, repo, prNumber, lc.ID) {
		c.dropRecordOf(ctx, kustomizationNamespace, kustomizationName, cacheKey, lc.ID)
		return false
	}
	return true
}

// commentDeleted reports whether GitHub answers 404 for a recorded comment:
// it was deleted on the PR (or the App lost access to the repository, which
// the next post then reports). Any other failure counts as present, so a
// GitHub hiccup doesn't re-run the analysis of an unchanged state.
func (c *Commenter) commentDeleted(ctx context.Context, owner, repo string, prNumber int, id int64) bool {
	if err := c.driver.GetComment(ctx, owner, repo, id); !errors.Is(err, ErrNotFound) {
		return false
	}
	slog.Default().Info("bridge PR comment was deleted on GitHub; it will be posted again",
		"owner", owner, "repo", repo, "pr", prNumber, "comment_id", id)
	return true
}

// dropRecordOf drops the comment record so the next post lists the PR's
// comments and posts a fresh one, but only while it still names id: a
// delivery may have recorded a new comment since the lookup. It holds the
// same locks as a delivery, so none can write a record between the check and
// the delete. If the wait for the lock is cut short, it leaves the record
// alone; the delivery then reposts through its own deleted-comment check.
func (c *Commenter) dropRecordOf(ctx context.Context, namespace, name, cacheKey string, id int64) {
	lock := c.lockForScope(namespace, name)
	lock.Lock()
	defer lock.Unlock()
	ctx, unlock, err := c.lockCommentRecord(ctx, cacheKey)
	if err != nil {
		return
	}
	defer unlock()
	cached, hit := c.cache.Get(ctx, cacheKey)
	if !hit {
		return
	}
	var lc lastComment
	if err := json.Unmarshal(cached, &lc); err != nil || lc.ID != id {
		return
	}
	if err := c.cache.Delete(ctx, cacheKey); err != nil {
		slog.Default().Warn("dropping the record of a deleted PR comment failed",
			"comment_id", id, "error", err.Error())
	}
}

// RemoveComment deletes the bridge's prior comment for a Kustomization scope.
// It's used when comment posting is suppressed (COMMENT_ON_SUCCESS=false on a
// now-healthy PR) but a stale comment from an earlier failing run may still be
// on the PR.
//
// Cache-guarded: a recorded comment ID → one DELETE; a recorded "no comment"
// → no API call at all, which keeps the healthy path free of GitHub round
// trips. Only without any record — the cache was lost (in-memory restart) or
// the entry expired (the Redis backstop) — does it list the PR's comments
// once to find the scope's comment, and then records "no comment" so the
// next healthy events skip the lookup. Without that fallback a stale failure
// comment would outlive its cache entry and stay on the PR for good.
//
// keepHistory mode is a no-op: that mode intentionally never deletes.
func (c *Commenter) RemoveComment(ctx context.Context, owner, repo, kustomizationNamespace, kustomizationName string, prNumber int) error {
	if c.keepHistory {
		return nil
	}
	lock := c.lockForScope(kustomizationNamespace, kustomizationName)
	lock.Lock()
	defer lock.Unlock()
	cacheKey := lastCommentCacheKey(owner, repo, prNumber, kustomizationNamespace, kustomizationName)
	// A recorded "no comment" needs no write, so the healthy steady state
	// doesn't pay for the cross-replica lock that guards the deletes below.
	if cached, hit := c.cache.Get(ctx, cacheKey); hit {
		var none lastComment
		if json.Unmarshal(cached, &none) == nil && none.None {
			metrics.FetchCacheHits.WithLabelValues("last_comment").Inc()
			return nil
		}
	}
	ctx, unlock, err := c.lockCommentRecord(ctx, cacheKey)
	if err != nil {
		return err
	}
	defer unlock()
	var ids []int64
	var lc lastComment
	if cached, hit := c.cache.Get(ctx, cacheKey); hit && json.Unmarshal(cached, &lc) == nil && (lc.ID != 0 || lc.None) {
		metrics.FetchCacheHits.WithLabelValues("last_comment").Inc()
		if lc.None {
			return nil
		}
		ids = []int64{lc.ID}
	} else {
		metrics.FetchCacheMisses.WithLabelValues("last_comment").Inc()
		mine, err := c.listScopedComments(ctx, owner, repo, prNumber, c.markerFor(kustomizationNamespace, kustomizationName))
		if err != nil {
			return err
		}
		for _, cm := range mine {
			ids = append(ids, cm.ID)
		}
	}
	// Drop the record before deleting: if the "no comment" record below
	// doesn't land, a record still naming the deleted comment would make a
	// later post of the same state skip, leaving the PR with no comment.
	if len(ids) > 0 {
		if err := c.cache.Delete(ctx, cacheKey); err != nil {
			return fmt.Errorf("drop comment record before removing: %w", err)
		}
	}
	for _, id := range ids {
		// A 404 means it's already gone (peer/user deleted it) — that's success.
		if derr := c.deleteComment(ctx, owner, repo, id); derr != nil {
			return fmt.Errorf("remove comment %d: %w", id, derr)
		}
	}
	c.cache.Put(ctx, cacheKey, encodeNoComment(), 0)
	return nil
}

// listScopedComments returns the bridge's comments for one scope's marker on a
// PR, across all pages. It fails while the App's identity is unknown.
func (c *Commenter) listScopedComments(ctx context.Context, owner, repo string, prNumber int, marker string) ([]Comment, error) {
	botLogin, err := c.appIdentity(ctx)
	if err != nil {
		return nil, err
	}
	comments, err := c.driver.ListComments(ctx, owner, repo, prNumber)
	if err != nil {
		return nil, fmt.Errorf("list comments: %w", err)
	}
	var mine []Comment
	for _, comment := range comments {
		if isBridgeComment(comment, marker, botLogin) {
			mine = append(mine, comment)
		}
	}
	return mine, nil
}

// maxCommentRunes keeps comment bodies under GitHub's 65,536-character limit,
// with headroom for characters GitHub may count twice (e.g. emoji). Larger
// bodies are rejected with a 422, which would fail the delivery — and roll
// back the dedupe mark, so every later event re-ran the whole analysis
// (LLM call included) only to be rejected again.
const maxCommentRunes = 64000

// fenceCloseReserve is room kept for the delimiter that closes a code block
// the cut left open — a newline plus a fence, which is rarely over 4 long.
const fenceCloseReserve = 16

// truncationNote replaces whatever truncateComment cuts off.
const truncationNote = "\n\n*Comment truncated: it exceeded GitHub's comment size limit. See the bridge logs for the full analysis.*\n"

// truncateComment cuts body to fit maxCommentRunes. The cut lands on the last
// line break before the limit (no half table row), closes a code fence the
// cut left open, and appends truncationNote. The marker and key header at
// the top are always kept. Bodies within the limit are returned unchanged.
func truncateComment(body string) string {
	if utf8.RuneCountInString(body) <= maxCommentRunes {
		return body
	}
	room := maxCommentRunes - utf8.RuneCountInString(truncationNote) - fenceCloseReserve
	kept := string([]rune(body)[:room])
	if i := strings.LastIndexByte(kept, '\n'); i > 0 {
		kept = kept[:i]
	}
	kept = markdown.CloseOpenFence(kept)
	slog.Default().Warn("PR comment exceeds GitHub's size limit; truncated",
		"runes", utf8.RuneCountInString(body), "limit", maxCommentRunes)
	return kept + truncationNote
}

// isBridgeComment reports whether comment is one the bridge wrote for this
// marker's scope: the marker is the body's first line (the bridge always puts
// it there) and the author is the bridge's App. A plain substring match would
// also claim — and delete — a user's comment that quotes the marker, or one
// whose text echoes it further down.
//
// botLogin is the App's bot login (`<slug>[bot]`, see ResolveIdentity).
// The author must be that login (logins are case-insensitive), so another
// bot or App posting a copied marker isn't mistaken for the bridge. An empty
// botLogin (identity unknown) matches nothing: no author can be confirmed,
// and neither can a comment without an Author (the driver leaves it empty
// for authors that can't be the bridge, such as human accounts).
func isBridgeComment(comment Comment, marker, botLogin string) bool {
	if botLogin == "" || comment.Author == "" {
		return false
	}
	if !strings.EqualFold(comment.Author, botLogin) {
		return false
	}
	return strings.HasPrefix(comment.Body, marker+"\n")
}

// cleanupTimeout bounds the deletes that follow a successful create.
const cleanupTimeout = 30 * time.Second

// cleanupContext detaches post-create cleanup from the caller's cancellation.
// Once the fresh comment is live, deleting its predecessor is what keeps the
// PR from showing two verdicts; a cancellation landing between the two calls
// (the pipeline deadline mid-swap) would otherwise leave the stale one
// behind — and with the PR-head's dedupe mark kept, no later post at that
// head sweeps it. Shutdown still stops it (see lifecycle), so the event's
// rollback runs before the process exits; the leftover is then swept by the
// next post for this scope.
func cleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return lifecycle.Detach(ctx, cleanupTimeout)
}

// Cross-replica comment lock. commentWorkTimeout bounds the list and create
// calls made under it; the deletes after a create get cleanupTimeout of their
// own, so the TTL covers both plus a margin for the record write. A crashed
// holder blocks the scope for at most commentLockTTL.
const (
	commentWorkTimeout = 60 * time.Second
	commentLockTTL     = commentWorkTimeout + cleanupTimeout + 10*time.Second
	commentLockPoll    = 200 * time.Millisecond
)

// lockCommentRecord takes the cross-replica lock for one (PR, scope) comment
// record (`<record key>:lock`, see fetchcache TryLock), waiting while another
// replica holds it, until ctx ends. The returned context bounds the caller's
// GitHub calls so they finish before the lock can lapse. A lock that can't be
// asked for (a backend error) is logged and the work runs serialized within
// this replica only, as SetPRLabels does; the in-memory backend grants it at
// once.
func (c *Commenter) lockCommentRecord(ctx context.Context, cacheKey string) (context.Context, func(), error) {
	for {
		start := time.Now() // taken before the lock, so the work ends no later
		release, ok, err := c.cache.TryLock(ctx, cacheKey+":lock", commentLockTTL)
		if err != nil {
			slog.Default().Warn("PR comment lock unavailable; proceeding without cross-replica serialization",
				"key", cacheKey, "error", err.Error())
			return ctx, func() {}, nil
		}
		if ok {
			wctx, cancel := context.WithDeadline(ctx, start.Add(commentWorkTimeout))
			return wctx, func() { cancel(); release() }, nil
		}
		select {
		case <-ctx.Done():
			return ctx, nil, fmt.Errorf("wait for PR comment lock: %w", ctx.Err())
		case <-time.After(commentLockPoll):
		}
	}
}

// createComment posts a fresh comment and returns its ID. It drops the
// scope's cached record first: until the caller records the new comment (see
// recordComment), the record must not claim a state the PR doesn't have — a
// stale ID, or "no comment" (which would make RemoveComment skip the new
// one). A cold cache sends the next post or removal to the list-based path.
// If the record can't be dropped, nothing is posted: the record would then
// outlive the swap, and a later post of the old state would trust it and skip
// the sweep, leaving both comments up.
func (c *Commenter) createComment(ctx context.Context, owner, repo string, prNumber int, commentBody, cacheKey string) (int64, error) {
	if err := c.cache.Delete(ctx, cacheKey); err != nil {
		return 0, fmt.Errorf("drop comment record before posting: %w", err)
	}
	id, err := c.driver.CreateComment(ctx, owner, repo, prNumber, commentBody)
	if err != nil {
		return 0, fmt.Errorf("create comment: %w", err)
	}
	return id, nil
}

// recordComment records the comment now live for this scope (its ID + body
// hash) so the next post can skip-if-unchanged and delete-by-ID on the fast
// path.
func (c *Commenter) recordComment(ctx context.Context, cacheKey string, id int64, hash string) {
	if id != 0 {
		c.cache.Put(ctx, cacheKey, encodeLastComment(id, hash), 0)
	}
}

// lastComment is the cached record of the comment the bridge last delivered
// for a (PR, Kustomization scope): its GitHub ID plus the hash of the body we
// wrote. The hash lets the next post short-circuit to "unchanged, do nothing"
// without a GitHub round-trip.
type lastComment struct {
	ID   int64  `json:"id"`
	Hash string `json:"hash"`
	// None records that the scope has no comment on the PR (RemoveComment
	// looked or deleted it), so later healthy events skip the lookup. Posting
	// overwrites it with the new comment's ID.
	None bool `json:"none,omitempty"`
}

func encodeLastComment(id int64, hash string) []byte {
	b, _ := json.Marshal(lastComment{ID: id, Hash: hash})
	return b
}

func encodeNoComment() []byte {
	b, _ := json.Marshal(lastComment{None: true})
	return b
}

// bodyHash is the content fingerprint used for skip-if-unchanged. SHA-256 is
// overkill for collision resistance here but it's cheap and unambiguous.
func bodyHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// lastCommentCacheKey is the cache key for "the comment ID this bridge
// last posted for (PR, Kustomization scope)". Format kept stable so a
// chart upgrade doesn't silently invalidate every operator's cache.
func lastCommentCacheKey(owner, repo string, prNumber int, ns, name string) string {
	return repoKey("last-comment", owner, repo, strconv.Itoa(prNumber), ns, name)
}

// deleteComment deletes a PR comment. A comment that is already gone (deleted
// by a peer replica or a person) counts as deleted.
func (c *Commenter) deleteComment(ctx context.Context, owner, repo string, id int64) error {
	if err := c.driver.DeleteComment(ctx, owner, repo, id); err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	return nil
}

// sweepComments deletes the comments ids and reports whether all are gone.
// A failed delete is logged with failMsg, and the sweep goes on with the next.
func (c *Commenter) sweepComments(ctx context.Context, owner, repo string, prNumber int, ids []int64, failMsg string) bool {
	swept := true
	for _, id := range ids {
		if err := c.deleteComment(ctx, owner, repo, id); err != nil {
			swept = false
			slog.Default().Warn(failMsg, "owner", owner, "repo", repo, "pr", prNumber, "comment_id", id, "error", err.Error())
		}
	}
	return swept
}
