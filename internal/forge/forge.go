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

// Package forge delivers the bridge's verdicts to the pull requests of a git
// forge. The Commenter holds everything that doesn't depend on the forge:
// finding the PRs behind a commit, the sticky per-Kustomization comment, the
// outcome labels, and the caching and locking around them. A Driver does the
// forge's API calls (see the github subpackage).
package forge

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Driver is the forge API the Commenter builds on. Implementations do no
// caching of their own (the Commenter caches) and read every page of a list.
//
// Errors: a missing object (comment, label on the PR, file, compare base)
// is reported as an error matching ErrNotFound (see NotFound), and a rate
// limit as a *RateLimitError. Other errors are returned as they are.
type Driver interface {
	// Identity returns the login the bridge's comments are authored by.
	Identity(ctx context.Context) (string, error)
	// ListPRsForCommit returns the PRs whose branch contains sha.
	ListPRsForCommit(ctx context.Context, owner, repo, sha string) ([]PRInfo, error)
	// CommitParents returns sha's parents in order: parents[0] is the branch
	// the commit was made on, parents[1..] the tips a merge commit merged in.
	CommitParents(ctx context.Context, owner, repo, sha string) ([]string, error)
	// DefaultBranch returns the repository's default branch name ("" when the
	// forge reports none).
	DefaultBranch(ctx context.Context, owner, repo string) (string, error)
	// MergeBase returns the merge base of base and head ("" when the forge
	// reports none).
	MergeBase(ctx context.Context, owner, repo, base, head string) (string, error)
	// IsAncestor reports whether ancestor is part of descendant's history: an
	// ancestor of it, or the same commit.
	IsAncestor(ctx context.Context, owner, repo, ancestor, descendant string) (bool, error)
	// PRHead returns the PR's current head SHA ("" when the forge reports
	// none).
	PRHead(ctx context.Context, owner, repo string, prNumber int) (string, error)
	// ListComments returns every comment on the PR.
	ListComments(ctx context.Context, owner, repo string, prNumber int) ([]Comment, error)
	// GetComment checks that the comment still exists.
	GetComment(ctx context.Context, owner, repo string, id int64) error
	// CreateComment posts a comment and returns its ID. IDs increase: a newer
	// comment has a higher ID.
	CreateComment(ctx context.Context, owner, repo string, prNumber int, body string) (int64, error)
	DeleteComment(ctx context.Context, owner, repo string, id int64) error
	// AddLabels adds labels to the PR, keeping the ones it has, and creates
	// labels the repository doesn't have yet.
	AddLabels(ctx context.Context, owner, repo string, prNumber int, names []string) error
	// RemoveLabel removes a label from the PR; ErrNotFound when the PR
	// doesn't carry it.
	RemoveLabel(ctx context.Context, owner, repo string, prNumber int, name string) error
	// ListPRFiles returns the files the PR changes. The processor acts on the
	// statuses "added", "modified", "removed" and "renamed", so a driver maps
	// its forge's names for these onto them (GitHub's are these already; it
	// also reports "copied", "changed" and "unchanged", which pass through).
	// ContentRef names the file's content for FileContent (for a removed
	// file, its content before the PR).
	ListPRFiles(ctx context.Context, owner, repo string, pr PRInfo) ([]PRFile, error)
	// FileContent returns the content a PRFile.ContentRef names.
	FileContent(ctx context.Context, owner, repo, ref string) ([]byte, error)
	// FileAtRef returns a file's content at a commit. found is false, with
	// no error, when path is no file there (absent, or a directory).
	FileAtRef(ctx context.Context, owner, repo, path, ref string) (content []byte, found bool, err error)
}

// Comment is a PR comment as the Commenter sees it.
type Comment struct {
	ID   int64
	Body string
	// Author is the login of the comment's author. Drivers leave it empty
	// when the author can't be the bridge (e.g. a human account), so such a
	// comment never counts as the bridge's own.
	Author string
}

// PRInfo is the minimum the bridge needs to know about a found pull request.
// Labels carries the PR's labels so the processor can apply the
// required-labels gate (config.prFilter.requiredLabels) without a second
// round-trip.
type PRInfo struct {
	Labels []string
	Merged bool
	Number int
	State  string // "open" or "closed"
	// HeadSHA is the PR's own head commit. It is the dedup identity for
	// per-PR analysis: a PR is analysed once per HeadSHA, so unrelated
	// advances of the Flux source branch don't trigger re-analysis. Empty
	// when the forge didn't surface a head (shouldn't happen for the
	// list-by-commit path, which always returns full PR objects).
	HeadSHA string
	// BaseSHA is the commit the PR targets (its base branch tip). Used to
	// fetch a changed file's BEFORE-state so an in-place resource removal (a
	// manifest commented out / a YAML doc deleted from a still-present file)
	// can be diffed against the head version. Empty when the forge didn't
	// surface a base.
	BaseSHA string
	// Epoch tells apart visits to the same head: the processor sets it when
	// the PR returns to a head it had left (a force-push back), so that visit
	// is analysed afresh. Empty for a head's first visit. Not cached.
	Epoch string `json:"-"`
}

// AdmissionKey is the head identity the dedupe records of this PR are keyed
// by: the head SHA, plus the epoch when the PR returned to the head.
func (pr PRInfo) AdmissionKey() string {
	if pr.Epoch == "" {
		return pr.HeadSHA
	}
	return pr.HeadSHA + "@" + pr.Epoch
}

// PRFile is the per-file PR data the processor needs for inventory-based
// attribution. Path is repo-root-relative; ContentRef names the file's
// content at the PR's head (for a removed file, before the PR), for
// FileResourceIDs. Status is "added" / "modified" / "removed" / "renamed".
type PRFile struct {
	Path string
	// ContentRef is opaque to the processor: a driver resolves it in
	// FileContent. For GitHub it is the file's git blob SHA. The JSON name
	// is the field's old name, so cached file lists stay readable.
	ContentRef string `json:"BlobSHA"`
	Status     string
	// PreviousPath is the file's path at the PR base when Status is
	// "renamed". Empty in file lists cached before it was recorded.
	PreviousPath string `json:",omitempty"`
}

// ErrNotFound matches the errors a Driver returns for a missing object.
var ErrNotFound = errors.New("not found")

// NotFound marks err as a missing object: errors.Is(result, ErrNotFound)
// holds, and the message stays err's own.
func NotFound(err error) error {
	return notFoundError{err: err}
}

type notFoundError struct{ err error }

func (e notFoundError) Error() string   { return e.err.Error() }
func (e notFoundError) Unwrap() []error { return []error{e.err, ErrNotFound} }

// RateLimitError is a forge rate limit. Err is the forge's own error, whose
// message it keeps.
type RateLimitError struct {
	// RetryAfter is how long the forge asked to wait (0 = no hint).
	RetryAfter time.Duration
	// Reset is when the forge's quota resets (zero = unknown).
	Reset time.Time
	Err   error
}

func (e *RateLimitError) Error() string { return e.Err.Error() }
func (e *RateLimitError) Unwrap() error { return e.Err }

// IsRateLimit reports whether err is a forge rate limit, even when wrapped
// through several layers of `fmt.Errorf("...: %w", …)`. Exposed so callers
// (the webhook handler, the processor) can short-circuit without retrying —
// re-firing the same SHA at a rate-limited forge only extends the cooldown.
// The processor holds the dedupe entry for RateLimitCooldown(err) so Flux's
// reconcile-interval re-fires don't keep hammering, then lets the next event
// retry.
func IsRateLimit(err error) bool {
	var rl *RateLimitError
	return errors.As(err, &rl)
}

// Rate-limit cooldown bounds. Secondary limits without a Retry-After ask
// clients to wait "at least a minute" and back off further on repeats.
// maxRateLimitCooldown must not exceed dedupe.MaxCooldown, which caps the
// cooldown the processor stores.
const (
	minRateLimitCooldown     = time.Minute
	maxRateLimitCooldown     = time.Hour
	defaultRateLimitCooldown = 10 * time.Minute
)

// RateLimitCooldown returns how long to stop retrying after err: the
// rate limit's Retry-After, or the time until its quota resets, clamped to
// [1m, 1h]; 10m when the forge gave no hint. A PRLabelCooldownError gives
// what is left of its cooldown. 0 if err is neither.
func RateLimitCooldown(err error) time.Duration {
	var d time.Duration
	var rl *RateLimitError
	var labelCooldownErr *PRLabelCooldownError
	switch {
	case errors.As(err, &labelCooldownErr):
		d = labelCooldownErr.Remaining
	case errors.As(err, &rl):
		if rl.RetryAfter > 0 {
			d = rl.RetryAfter
		} else if !rl.Reset.IsZero() {
			d = time.Until(rl.Reset)
		}
	default:
		return 0
	}
	if d <= 0 {
		d = defaultRateLimitCooldown
	}
	return min(max(d, minRateLimitCooldown), maxRateLimitCooldown)
}

// PRLabelCooldownError reports that SetPRLabels wrote nothing because an
// earlier label reconcile for the PR hit a GitHub rate limit whose cooldown
// hasn't ended. RateLimitCooldown reads Remaining from it, so a caller backs
// off as it would for the rate limit itself.
type PRLabelCooldownError struct{ Remaining time.Duration }

func (e *PRLabelCooldownError) Error() string {
	return fmt.Sprintf("PR labels cooling down after a GitHub rate limit (%s left)", e.Remaining.Round(time.Second))
}
