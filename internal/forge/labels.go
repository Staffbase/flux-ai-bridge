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
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/staffbase/flux-ai-bridge/internal/metrics"
)

// lockForPRLabels returns the stripe mutex serializing SetPRLabels for an
// (owner, repo, PR). Same PR always maps to the same stripe; see the
// labelLocks field doc for why this is striped rather than per-key.
func (c *Commenter) lockForPRLabels(owner, repo string, prNumber int) *sync.Mutex {
	h := fnv.New32a()
	// hash.Hash.Write never returns an error; discard explicitly for errcheck.
	_, _ = fmt.Fprintf(h, "%s/%s#%d", owner, repo, prNumber)
	return &c.labelLocks[h.Sum32()%uint32(len(c.labelLocks))]
}

// Default outcome label names. Used when Options.PRLabelSuccess/PRLabelFailure
// are empty. Configurable per install so operators can match an existing
// merge-gate convention; whatever names are chosen become the contract a
// downstream GitHub Action keys on, so changing them later silently breaks
// branch-protection rules — treat as a contract once set.
const (
	DefaultPRLabelSuccess = "flux-success"
	DefaultPRLabelFailure = "flux-failed"
	DefaultPRLabelWarning = "flux-warning"
)

// ErrPRLabelsLocked reports that SetPRLabels skipped its reconcile because
// another replica holds the PR's label lock. Nothing was written, not even the
// outcome record, so the caller treats it like any label failure: a later
// event reconciles the labels again.
var ErrPRLabelsLocked = errors.New("PR labels are being reconciled by another replica")

// ErrPRHeadMoved reports that SetPRLabels wrote nothing because the PR's live
// head is no longer the commit the outcome was computed for: the PR lookup
// behind it was cached, and a push or force-push moved the head since. The
// outcome describes a commit the PR doesn't carry, so there is nothing to
// retry; the current head's own events label it.
var ErrPRHeadMoved = errors.New("PR head moved past the analysed commit")

// Outcome is the bridge's classification of a Kustomization analysis.
// Mirrors the marker emoji vocabulary in processor.buildKstatusBody
// (✅ / ❌ / ⚠️) but as an enum the GitHub layer can switch on without
// importing the processor.
type Outcome string

const (
	OutcomeSuccess Outcome = "success"
	OutcomeFailure Outcome = "failure"
	OutcomeWarning Outcome = "warning"
	// OutcomeNone means "remove all bridge labels" — used when a PR no longer
	// has any attributed Kustomization (e.g. its last touching scope was
	// de-scoped). Distinct from OutcomeWarning, which now applies the warning
	// label rather than clearing.
	OutcomeNone Outcome = "none"
)

// SetPRLabels reconciles the bridge's outcome labels on a single PR. Each
// outcome adds its own label and removes the other two:
//
//   - OutcomeSuccess → add `flux-success`,  remove `flux-failed` + `flux-warning`
//   - OutcomeFailure → add `flux-failed`,   remove `flux-success` + `flux-warning`
//   - OutcomeWarning → add `flux-warning`,  remove `flux-success` + `flux-failed`
//   - OutcomeNone    → remove ALL three (the PR no longer has any attributed
//     Kustomization — clear stale state)
//
// A renamed label (PR_LABEL_*) is cleaned up too: the outcome record names the
// labels it was written under, so when the label its outcome applied is no
// longer configured, that old name is removed first. Without a record (the
// in-memory cache after a restart, or an expired entry) the old name stays.
//
// Colliding names are safe: a name in the add set is never removed, so
// configuring labelWarning == labelFailure makes a warning apply the failed
// label (and a merge gate keyed on it blocks) WITHOUT the add/remove pair
// cancelling out. Empty names are skipped.
//
// GitHub's POST /issues/{n}/labels is server-side idempotent (existing
// labels are not duplicated) and auto-creates labels that don't exist
// on the repo. DELETE /issues/{n}/labels/{label} returns 404 when the
// label isn't present; we swallow that as a no-op.
//
// Transition-only writes: the last outcome successfully written per PR
// is cached in the same fetchcache the commenter already uses (Redis
// when wired for cross-replica sharing, in-memory LRU otherwise). A
// subsequent call with the same outcome returns without any GitHub API
// traffic — the common steady-state case is a stream of healthy
// reconciles that all map to OutcomeSuccess, and we don't want to burn
// labels-API round-trips re-asserting state that already matches. The
// cache is updated only after every label op succeeds, so a partial
// failure leaves the slot empty and the next call retries.
//
// Cache key is PR-global (no Kustomization scope) because the LABEL is
// PR-global. Two Kustomizations that disagree about the outcome on the
// same PR will alternately overwrite — last-write-wins — and each
// disagreement bypasses the cache (different outcome → cache mismatch
// → API call). Manual edits in the GitHub UI are NOT detected within a
// head: a reviewer who removes the bridge's label has deliberately
// overridden it, and that stands for the current head. The cache entry
// is scoped to (PR, head SHA), so a NEW COMMIT always re-asserts the
// labels — observed in practice where a manually-removed flux-success
// was never restored because the cache was PR-scoped and the new head's
// identical aggregate hit it.
//
// Across replicas: with the Redis/Valkey fetchcache, the read-reconcile-write
// runs under a per-PR lock (`pr-outcome:<owner>/<repo>/<pr>:lock`, TTL
// prLabelLockTTL) so two replicas can't interleave their add/remove calls and
// leave conflicting labels. While another replica holds it, the call writes
// nothing — not even the outcome record — and returns ErrPRLabelsLocked, so
// the caller retries on a later event. If the lock can't be asked for (a
// backend error), nothing changes either and that error is returned, as when
// the record can't be dropped before the first label write.
// The in-memory backend serves one replica and grants the lock at once.
//
// Before it changes a label, it reads the PR's live head: the head SHA the
// caller passes comes from the cached PR lookup (up to PRsForCommitTTL old),
// so after a push or force-push an analysis of the old head could otherwise
// overwrite the labels of the head the PR now carries. When they differ,
// nothing is written and ErrPRHeadMoved is returned. The read runs only when a
// write is due (an unchanged outcome returns before it), and an empty head on
// either side skips the check.
//
// A GitHub rate limit on any of these calls starts a per-PR label cooldown
// (`pr-outcome:<owner>/<repo>/<pr>:cooldown`, for RateLimitCooldown of the
// error) in the same cache, so it holds across replicas. Until it ends, a call
// that would write returns a PRLabelCooldownError without any GitHub traffic.
// Every caller is covered, the re-assert of a skipped head included, so an
// event can't retry the labels before GitHub's Retry-After.
//
// Any other API error is returned to the caller. The caller (processor)
// treats label failures as non-fatal — the comment has already been
// posted at that point, so a label hiccup shouldn't tank the pipeline.
//
// Permissions: requires GitHub App `Pull requests: Read & Write` and
// `Issues: Read & Write` (the label API treats PRs as issues, but GitHub
// checks the pull request permission). The comment surface needs the same.
func (c *Commenter) SetPRLabels(ctx context.Context, owner, repo string, prNumber int, headSHA string, outcome Outcome) (err error) {
	mu := c.lockForPRLabels(owner, repo, prNumber)
	mu.Lock()
	defer mu.Unlock()

	cacheKey := prOutcomeCacheKey(owner, repo, prNumber)
	record := c.prOutcomeRecord(headSHA, outcome)
	cached, hit := c.cache.Get(ctx, cacheKey)
	if hit && string(cached) == record {
		metrics.FetchCacheHits.WithLabelValues("pr_outcome").Inc()
		return nil
	}

	cooldownKey := prLabelCooldownKey(owner, repo, prNumber)
	if cerr := c.labelCooldown(ctx, cooldownKey); cerr != nil {
		return cerr
	}

	// The mutex above serializes this replica only. The label lock serializes
	// the replicas sharing the Redis/Valkey cache (the in-memory backend grants
	// it at once). A held lock skips this reconcile: no write, no record, and an
	// error so the caller retries on a later event. So does a lock that can't
	// be asked for: running unserialized, two replicas could interleave their
	// add/remove calls and leave neither outcome label on the PR.
	lockDeadline := time.Now().Add(prLabelLockTTL) // set before the lock, so it ends no later
	release, locked, err := c.cache.TryLock(ctx, prLabelLockKey(owner, repo, prNumber), prLabelLockTTL)
	switch {
	case err != nil:
		return fmt.Errorf("take PR label lock: %w", err)
	case !locked:
		slog.Default().Debug("PR labels locked by another replica; skipping this reconcile",
			"owner", owner, "repo", repo, "pr", prNumber, "outcome", string(outcome))
		return ErrPRLabelsLocked
	default:
		defer release()
		// Registered after release, so it runs first: a rate limit's cooldown
		// is stored before another replica can take the lock and call GitHub.
		cooldownCtx := ctx // ctx gets a deadline below; the cooldown write must outlive it
		defer func() {
			if d := RateLimitCooldown(err); d > 0 && !errors.As(err, new(*PRLabelCooldownError)) {
				c.cache.Put(cooldownCtx, cooldownKey, []byte(time.Now().Add(d).Format(time.RFC3339Nano)), d)
			}
		}()
		// Re-read under the lock: the replica that held it may have just
		// written this very outcome, or started a cooldown.
		cached, hit = c.cache.Get(ctx, cacheKey)
		if hit && string(cached) == record {
			metrics.FetchCacheHits.WithLabelValues("pr_outcome").Inc()
			return nil
		}
		if cerr := c.labelCooldown(ctx, cooldownKey); cerr != nil {
			return cerr
		}
	}
	// Keep the writes inside the lock's TTL, so the lock can't lapse while
	// this replica still writes and let another one interleave.
	ctx, cancel := context.WithDeadline(ctx, lockDeadline)
	defer cancel()
	metrics.FetchCacheMisses.WithLabelValues("pr_outcome").Inc()

	if headSHA != "" {
		live, err := c.LivePRHead(ctx, owner, repo, prNumber)
		if err != nil {
			return fmt.Errorf("read PR head before the label write: %w", err)
		}
		if live != "" && !strings.EqualFold(live, headSHA) {
			return fmt.Errorf("%w: labels computed for %s, PR head is %s", ErrPRHeadMoved, headSHA, live)
		}
	}

	var add, remove []string
	switch outcome {
	case OutcomeSuccess:
		add = []string{c.labelSuccess}
		remove = []string{c.labelFailure, c.labelWarning}
	case OutcomeFailure:
		add = []string{c.labelFailure}
		remove = []string{c.labelSuccess, c.labelWarning}
	case OutcomeWarning:
		add = []string{c.labelWarning}
		remove = []string{c.labelSuccess, c.labelFailure}
	case OutcomeNone:
		remove = []string{c.labelSuccess, c.labelFailure, c.labelWarning}
	default:
		return fmt.Errorf("unknown outcome %q", outcome)
	}
	// Collision-safe reconcile: drop empty names, and never remove a label we
	// are also adding (operators may set two label names equal — e.g.
	// labelWarning == labelFailure — so a warning blocks the same gate a failure
	// does; without this the add/remove pair would cancel out into a no-op).
	add = dedupeNonEmpty(add, nil)
	addSet := make(map[string]struct{}, len(add))
	for _, l := range add {
		addSet[l] = struct{}{}
	}
	remove = dedupeNonEmpty(remove, addSet)

	// A label renamed since the record was written: remove the old name the
	// bridge applied. This runs before the record is dropped, so a failed
	// removal keeps the old name known and the next call retries it.
	if hit {
		if retired := c.retiredLabel(string(cached)); retired != "" {
			if err := c.removeLabel(ctx, owner, repo, prNumber, retired); err != nil {
				return fmt.Errorf("remove renamed label %q: %w", retired, err)
			}
		}
	}

	// The record describes the labels this reconcile is about to change. Drop
	// it before the first mutation: if a later step fails, a call with the old
	// outcome must reconcile again rather than trust a record the PR no
	// longer matches (e.g. both the old and the new label on it). The drop
	// must be confirmed, so no label changes when it fails; it runs on a miss
	// too, since a failed read can hide a record that is still there.
	if err := c.cache.Delete(ctx, cacheKey); err != nil {
		return fmt.Errorf("drop label outcome record before reconciling: %w", err)
	}
	if len(add) > 0 {
		if err := c.driver.AddLabels(ctx, owner, repo, prNumber, add); err != nil {
			return fmt.Errorf("add labels %v: %w", add, err)
		}
	}
	for _, label := range remove {
		if err := c.removeLabel(ctx, owner, repo, prNumber, label); err != nil {
			return fmt.Errorf("remove label %q: %w", label, err)
		}
	}
	// Record the new state ONLY after every label op succeeded; partial
	// failure leaves the cache empty so the next call retries the full
	// reconciliation rather than skipping based on a half-applied state.
	// Head-scoped value: a new commit misses and re-asserts the labels.
	c.cache.Put(ctx, cacheKey, []byte(record), 0)
	return nil
}

// prOutcomeRecord is the cached value for an outcome written at a head. It
// names the configured labels too, so renaming one (a new merge-gate label)
// re-applies the labels at the same head instead of hitting a record written
// under the old names, and the next reconcile removes the old name the record's
// outcome applied (retiredLabel).
func (c *Commenter) prOutcomeRecord(headSHA string, outcome Outcome) string {
	return fmt.Sprintf("%s|%s|%q|%q|%q", headSHA, outcome, c.labelSuccess, c.labelFailure, c.labelWarning)
}

// retiredLabel returns the label a prOutcomeRecord's outcome applied under the
// names it was written with, when that name is no longer configured; "" when
// nothing was retired or the record has another format (an older record
// without names). Only the applied label counts: the record's reconcile
// removed the other names, so one of them on the PR was put there by someone
// else.
func (c *Commenter) retiredLabel(record string) string {
	head, rest, ok := strings.Cut(record, "|")
	if !ok || head == "" {
		return ""
	}
	outcome, rest, ok := strings.Cut(rest, "|")
	if !ok {
		return ""
	}
	names := make([]string, 0, 3)
	for i := range 3 {
		if i > 0 {
			if rest, ok = strings.CutPrefix(rest, "|"); !ok {
				return ""
			}
		}
		quoted, err := strconv.QuotedPrefix(rest)
		if err != nil {
			return ""
		}
		name, err := strconv.Unquote(quoted)
		if err != nil {
			return ""
		}
		names = append(names, name)
		rest = rest[len(quoted):]
	}
	if rest != "" {
		return ""
	}
	var applied string
	switch Outcome(outcome) {
	case OutcomeSuccess:
		applied = names[0]
	case OutcomeFailure:
		applied = names[1]
	case OutcomeWarning:
		applied = names[2]
	default:
		return ""
	}
	if applied == "" || applied == c.labelSuccess || applied == c.labelFailure || applied == c.labelWarning {
		return ""
	}
	return applied
}

// dedupeNonEmpty returns in with empty strings dropped, duplicates collapsed,
// and (when exclude is non-nil) any member of exclude removed. Order is
// preserved. Used by SetPRLabels so the remove set never contains a label the
// add set already carries (exclude = the add set) and so a label configured to
// the same name twice doesn't produce a duplicate API call.
func dedupeNonEmpty(in []string, exclude map[string]struct{}) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s == "" {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		if exclude != nil {
			if _, skip := exclude[s]; skip {
				continue
			}
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

// prLabelLockTTL bounds how long one replica holds a PR's label lock. A
// reconcile is at most four label calls (three, plus removing a renamed
// label's old name), normally well under a second each; SetPRLabels cuts its
// writes off at this TTL, so a lapsed lock never covers a write still in
// flight. A crashed holder blocks the PR's labels for at most this long.
const prLabelLockTTL = 30 * time.Second

// prLabelLockKey names the lock that serializes SetPRLabels for one PR across
// replicas, next to the PR's outcome record.
func prLabelLockKey(owner, repo string, prNumber int) string {
	return prOutcomeCacheKey(owner, repo, prNumber) + ":lock"
}

// LivePRHead reads the PR's current head SHA from GitHub, uncached: the PR
// lookup behind PRInfo.HeadSHA is cached and can name a head the PR has left.
// Empty when GitHub returns no head.
func (c *Commenter) LivePRHead(ctx context.Context, owner, repo string, prNumber int) (string, error) {
	return c.driver.PRHead(ctx, owner, repo, prNumber)
}

// prLabelCooldownKey holds the end of a PR's label cooldown after a GitHub
// rate limit (see SetPRLabels).
func prLabelCooldownKey(owner, repo string, prNumber int) string {
	return prOutcomeCacheKey(owner, repo, prNumber) + ":cooldown"
}

// labelCooldown returns a PRLabelCooldownError while the cooldown stored under
// key runs, nil otherwise.
func (c *Commenter) labelCooldown(ctx context.Context, key string) error {
	until, cooling := c.cache.Get(ctx, key)
	if !cooling {
		return nil
	}
	if t, err := time.Parse(time.RFC3339Nano, string(until)); err == nil && time.Now().Before(t) {
		return &PRLabelCooldownError{Remaining: time.Until(t)}
	}
	return nil
}

// prOutcomeCacheKey is the cache key for "the outcome this bridge last
// wrote to this PR". PR-global (no Kustomization scope) because the
// label is PR-global.
func prOutcomeCacheKey(owner, repo string, prNumber int) string {
	return repoKey("pr-outcome", owner, repo, strconv.Itoa(prNumber))
}

// removeLabel removes a label from a PR. A label that isn't on the PR counts
// as removed, so the outcome transitions stay idempotent across replays.
func (c *Commenter) removeLabel(ctx context.Context, owner, repo string, prNumber int, label string) error {
	if err := c.driver.RemoveLabel(ctx, owner, repo, prNumber, label); err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	return nil
}
