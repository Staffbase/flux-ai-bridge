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

package forge_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/staffbase/flux-ai-bridge/internal/fetchcache"
	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/forgetest"
)

// deletedCommentIDs returns the IDs of every DeleteComment call the fake
// received, in order, whether the delete succeeded or not.
func deletedCommentIDs(fake *forgetest.FakeDriver) []int64 {
	var ids []int64
	for _, c := range fake.Log() {
		if c.Method == "DeleteComment" {
			ids = append(ids, c.ID)
		}
	}
	return ids
}

// commentOpsSince names the comment writes and lists in the fake's log from
// index from on ("list", "create", "delete"), joined by commas. Lookups the
// swap makes on the side (Identity, GetComment) are left out, so a test can
// pin the order of the calls that change what the PR shows.
func commentOpsSince(fake *forgetest.FakeDriver, from int) string {
	names := map[string]string{"ListComments": "list", "CreateComment": "create", "DeleteComment": "delete"}
	var ops []string
	for _, c := range fake.Log()[from:] {
		if op, ok := names[c.Method]; ok {
			ops = append(ops, op)
		}
	}
	return strings.Join(ops, ",")
}

// failMethod returns a hook that fails every call to method with err while
// fail is set.
func failMethod(method string, fail *atomic.Bool, err error) func(context.Context, forgetest.Call) error {
	return func(_ context.Context, c forgetest.Call) error {
		if c.Method == method && fail.Load() {
			return err
		}
		return nil
	}
}

func TestPostOrUpdateComment_CreatesNew(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	c := newTestCommenter(fake, forge.Options{})

	if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "flux-system", "podinfo", 42, "hello"); err != nil {
		t.Fatalf("PostOrUpdateComment: %v", err)
	}
	if fake.Calls("CreateComment") == 0 {
		t.Fatal("expected a new comment to be created")
	}
}

// TestPostOrUpdateComment_PreservesOtherKustomizationMarkers is the
// regression test for the user-reported "PRs having comments of different
// kustomizations" symptom. The bug: a single global marker meant
// kustomization-B's PostOrUpdateComment deleted kustomization-A's prior
// comment on the same PR.
//
// This pins marker scoping: posting for ns/A must NOT touch a comment carrying
// the ns/B marker (or the legacy unscoped marker — those belong to no specific
// Kustomization and we don't have safe attribution). On a changed analysis the
// prior ns/A comment is deleted and recreated (so the reviewer is notified);
// the other markers are left strictly alone.
func TestPostOrUpdateComment_PreservesOtherKustomizationMarkers(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	// Three prior comments on PR 42, all by the bridge's App:
	//   idA → ns/A      (must be deleted+recreated; same scope as the post)
	//   ns/B            (must be PRESERVED; different Kustomization)
	//   unscoped        (must be PRESERVED; legacy bridge versions)
	idA := fake.AddComment(42, forgetest.DefaultLogin, "<!-- flux-ai-bridge:flux-system/a -->\nold A")
	fake.AddComment(42, forgetest.DefaultLogin, "<!-- flux-ai-bridge:flux-system/b -->\nold B")
	fake.AddComment(42, forgetest.DefaultLogin, "<!-- flux-ai-bridge -->\nlegacy")
	c := newTestCommenter(fake, forge.Options{})

	// Post for ns/A.
	if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "flux-system", "a", 42, "new A"); err != nil {
		t.Fatalf("PostOrUpdateComment: %v", err)
	}
	if fake.Calls("CreateComment") == 0 {
		t.Fatal("expected a fresh ns/A comment to be created")
	}
	if deletedIDs := deletedCommentIDs(fake); len(deletedIDs) != 1 || deletedIDs[0] != idA {
		t.Fatalf("expected exactly one delete (id=%d, the prior ns/A comment); got %v", idA, deletedIDs)
	}
}

func TestPostOrUpdateComment_RecreatesOnChange(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	// Same-scoped prior comment with a DIFFERENT body must be deleted and a
	// fresh one posted (so the reviewer gets a notification for the update).
	existing := fake.AddComment(42, forgetest.DefaultLogin, "<!-- flux-ai-bridge:flux-system/podinfo -->\nold text")
	c := newTestCommenter(fake, forge.Options{})

	if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "flux-system", "podinfo", 42, "new text"); err != nil {
		t.Fatalf("PostOrUpdateComment: %v", err)
	}
	if !slices.Contains(deletedCommentIDs(fake), existing) {
		t.Fatal("expected the changed prior comment to be deleted")
	}
	if fake.Calls("CreateComment") == 0 {
		t.Fatal("expected a fresh comment to be created after delete")
	}
}

// TestPostOrUpdateComment_SkipsWhenUnchanged is the core regression for the
// reported symptom: on a busy source branch the bridge re-rendered the same
// analysis every time the Flux revision advanced and delete+recreated the PR
// comment, spamming subscribers. With content-hash idempotency, an identical
// body must touch nothing — no edit, no delete, no create.
func TestPostOrUpdateComment_SkipsWhenUnchanged(t *testing.T) {
	marker := "<!-- flux-ai-bridge:flux-system/podinfo -->"
	// The existing comment carries the embedded stability-key marker exactly
	// as the bridge posts it (sha256 of marker+"\n"+stabilityKey; plain
	// PostOrUpdateComment uses the body as its own key).
	sum := sha256.Sum256([]byte(marker + "\nsame body"))
	keyMarker := "<!-- flux-ai-bridge-key:" + hex.EncodeToString(sum[:]) + " -->"
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	fake.AddComment(42, forgetest.DefaultLogin, marker+"\n"+keyMarker+"\nsame body")
	before := fake.Comments(42)
	c := newTestCommenter(fake, forge.Options{})

	// Body renders to exactly the existing comment's body → no-op.
	if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "flux-system", "podinfo", 42, "same body"); err != nil {
		t.Fatalf("PostOrUpdateComment: %v", err)
	}
	// The driver has no edit call, so an edit could only show as a changed
	// comment: the PR must still carry the very same comment.
	edited := !slices.Equal(fake.Comments(42), before)
	deleted := fake.Calls("DeleteComment") != 0
	created := fake.Calls("CreateComment") != 0
	if edited || deleted || created {
		t.Fatalf("expected a no-op for identical body; edited=%v deleted=%v created=%v", edited, deleted, created)
	}
}

// TestPostOrUpdateComment_SerializesConcurrentPostsForSameScope is the
// regression test for the duplicate-comment race: two goroutines posting
// for the same (namespace, name) scope must not both pass the list-delete
// step before either creates. With the per-scope mutex in place, the
// second goroutine sees the first's comment in its list step and deletes
// it before creating, leaving exactly one current comment on the PR.
//
// The fake driver holds the shared state: the comments ListComments returns,
// changed by CreateComment and DeleteComment. The assertion is on the final
// comment count after both goroutines complete — before the fix it would be
// 2; with the fix it must be 1.
func TestPostOrUpdateComment_SerializesConcurrentPostsForSameScope(t *testing.T) {
	const slowdown = 30 * time.Millisecond // widen the race window

	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	fake.SetHook(func(_ context.Context, call forgetest.Call) error {
		// Simulate API latency between list and the caller's subsequent
		// delete/create. Without the per-scope mutex, both goroutines'
		// list calls return [] (no prior comments) and both proceed
		// straight to create, ending with two entries.
		if call.Method == "ListComments" {
			time.Sleep(slowdown)
		}
		return nil
	})
	c := newTestCommenter(fake, forge.Options{})

	var wg sync.WaitGroup
	for i, body := range []string{"first analysis", "second analysis"} {
		wg.Go(func() {
			// Same Kustomization scope (flux-system/podinfo) for both
			// goroutines — that's the racing case. Tiny stagger so the
			// goroutines don't even start the list call at exactly the
			// same instant (which would just exercise sleep-ordering).
			if i == 1 {
				time.Sleep(slowdown / 2)
			}
			if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "flux-system", "podinfo", 42, body); err != nil {
				t.Errorf("goroutine %d PostOrUpdateComment: %v", i, err)
			}
		})
	}
	wg.Wait()

	if comments := fake.Comments(42); len(comments) != 1 {
		t.Fatalf("expected exactly 1 comment after concurrent posts (per-scope mutex should serialize them); got %d: %+v", len(comments), comments)
	}
}

// TestPostOrUpdateComment_KeepHistory_DoesNotDelete verifies that when
// Options.KeepCommentHistory is true the commenter posts a fresh comment
// *without* deleting prior marker-bearing comments. Use case: testing a
// commit toggle (healthy → broken → healthy) and wanting to see the
// chronological trail on the PR.
func TestPostOrUpdateComment_KeepHistory_DoesNotDelete(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	fake.AddComment(42, forgetest.DefaultLogin, "<!-- flux-ai-bridge -->\nold text")
	c := newTestCommenter(fake, forge.Options{KeepCommentHistory: true})

	if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "flux-system", "podinfo", 42, "new text"); err != nil {
		t.Fatalf("PostOrUpdateComment: %v", err)
	}
	if fake.Calls("DeleteComment") != 0 {
		t.Fatal("KeepCommentHistory=true must NOT delete prior marker comments")
	}
	if fake.Calls("CreateComment") == 0 {
		t.Fatal("expected a fresh comment to be created")
	}
}

// TestPostOrUpdateComment_LastCommentCacheSkipsListComments is the
// load-bearing regression test for the second-and-subsequent posts to the
// same (PR, Kustomization scope). The first post pays for ListComments; every
// subsequent post MUST skip ListComments and act on the cached comment ID
// directly — delete+recreate when the body changed, and do NOTHING at all
// when it didn't (skip-if-unchanged).
//
// Without this, an autodev batch with 200 PRs × N events burns 200×N
// ListComments calls. With it, only the first event per (PR, scope) lists.
func TestPostOrUpdateComment_LastCommentCacheSkipsListComments(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	fake.AddComment(42, forgetest.DefaultLogin, "<!-- flux-ai-bridge:apps/api -->\nold")
	c := newTestCommenter(fake, forge.Options{
		Cache: fetchcache.NewLRU(64),
	})

	ctx := context.Background()

	// FIRST post: cache miss → ListComments finds the old comment (different
	// body) → delete it + create a fresh one.
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body 1"); err != nil {
		t.Fatalf("first post: %v", err)
	}
	if got := fake.Calls("ListComments"); got != 1 {
		t.Errorf("first post: expected 1 ListComments (cache miss), got %d", got)
	}
	if deletes, creates := fake.Calls("DeleteComment"), fake.Calls("CreateComment"); deletes != 1 || creates != 1 {
		t.Errorf("first post: expected delete(old)+create (delete=1 create=1); got delete=%d create=%d", deletes, creates)
	}

	// SECOND post, different body: cache HIT → delete-by-cached-ID + create,
	// no ListComments.
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body 2"); err != nil {
		t.Fatalf("second post: %v", err)
	}
	if got := fake.Calls("ListComments"); got != 1 {
		t.Errorf("second post: ListComments must be SKIPPED on cache hit; got %d (want 1)", got)
	}
	if got := fake.Calls("CreateComment"); got != 2 {
		t.Errorf("second post: expected 2 total creates, got %d", got)
	}

	// THIRD post, IDENTICAL body to the second: cache hit + hash match →
	// no forge mutation at all (no list, no delete, no create).
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body 2"); err != nil {
		t.Fatalf("third post: %v", err)
	}
	if got := fake.Calls("ListComments"); got != 1 {
		t.Errorf("third post: ListComments must STILL be skipped; got %d (want 1)", got)
	}
	if got := fake.Calls("CreateComment"); got != 2 {
		t.Errorf("third post: identical body must be a no-op; expected creates to stay at 2, got %d", got)
	}
}

// TestPostOrUpdateComment_DeleteCache404Tolerant covers the race-recovery
// path: when the cached comment ID returns 404 on DELETE (a peer replica or
// user already removed it), the bridge treats it as "already gone," posts the
// fresh comment, and does NOT fall back to ListComments — nothing of our
// marker remains by the time the 404 returns.
func TestPostOrUpdateComment_DeleteCache404Tolerant(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	fake.SetHook(func(_ context.Context, call forgetest.Call) error {
		if call.Method == "DeleteComment" {
			// Always 404 to simulate "comment already gone when we tried to
			// delete our cached ID": someone else removed it just before.
			fake.DropComment(call.ID)
			return forge.NotFound(fmt.Errorf("comment %d not found", call.ID))
		}
		return nil
	})
	c := newTestCommenter(fake, forge.Options{
		Cache: fetchcache.NewLRU(64),
	})
	ctx := context.Background()

	// First post seeds the cache (empty list → create).
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body 1"); err != nil {
		t.Fatalf("first post: %v", err)
	}
	listAfterFirst := fake.Calls("ListComments") // 1 (cache miss)

	// Second post, different body: cache hit → DELETE returns 404 (already
	// gone) → tolerated → CreateComment, NO ListComments fallback.
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body 2"); err != nil {
		t.Fatalf("second post (DELETE-404 path): %v", err)
	}
	if got := fake.Calls("DeleteComment"); got != 1 {
		t.Errorf("expected exactly one delete attempt; got %d", got)
	}
	if got := fake.Calls("ListComments"); got != listAfterFirst {
		t.Errorf("DELETE-404 must NOT trigger ListComments fallback; got %d total (want %d)", got, listAfterFirst)
	}
	if got := fake.Calls("CreateComment"); got != 2 {
		t.Errorf("expected 2 total CreateComment calls (one per post); got %d", got)
	}
}

// TestPostOrUpdateComment_KeepHistoryBypassesLastCommentCache: when
// keepHistory mode is on, the bridge appends comments without deleting.
// The last-comment cache MUST NOT be consulted (there's no DELETE to
// optimise) and the result also MUST NOT pollute the cache (a future
// non-keepHistory operator change would then DELETE the wrong comment).
func TestPostOrUpdateComment_KeepHistoryBypassesLastCommentCache(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	c := newTestCommenter(fake, forge.Options{
		KeepCommentHistory: true,
		Cache:              fetchcache.NewLRU(64),
	})
	ctx := context.Background()

	for i := range 3 {
		if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body"); err != nil {
			t.Fatalf("post %d: %v", i, err)
		}
	}
	if got := fake.Calls("ListComments"); got != 0 {
		t.Errorf("keepHistory must skip ListComments; got %d", got)
	}
	if got := fake.Calls("DeleteComment"); got != 0 {
		t.Errorf("keepHistory must NOT delete prior comments; got %d", got)
	}
	if got := fake.Calls("CreateComment"); got != 3 {
		t.Errorf("expected 3 CreateComment calls (one per post); got %d", got)
	}
}

func TestPostOrUpdateComment_CreateBeforeDelete(t *testing.T) {
	var failCreate atomic.Bool
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	// A failed create changes nothing on the fake, like a 502 from GitHub.
	fake.SetHook(failMethod("CreateComment", &failCreate, errors.New("502 bad gateway")))
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})
	ctx := context.Background()

	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body 1"); err != nil {
		t.Fatalf("first post: %v", err)
	}
	from := len(fake.Log()) // only observe the swap

	// Changed body via the cache-hit fast path: create must precede delete.
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body 2"); err != nil {
		t.Fatalf("second post: %v", err)
	}
	if got := commentOpsSince(fake, from); got != "create,delete" {
		t.Fatalf("swap order must be create-then-delete, got [%s]", got)
	}

	// Failed create: the old comment must NOT be deleted. The cache is left
	// cold (the create may have landed despite the error), so the next
	// attempt lists the comments and retries the full swap.
	from = len(fake.Log())
	failCreate.Store(true)
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body 3"); err == nil {
		t.Fatal("failed create must surface an error")
	}
	failCreate.Store(false)
	if got := commentOpsSince(fake, from); got != "create" {
		t.Fatalf("failed create must not delete the old comment, got [%s]", got)
	}
	// Retry succeeds and swaps in order again, removing the old comment.
	from = len(fake.Log())
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body 3"); err != nil {
		t.Fatalf("retry post: %v", err)
	}
	if got := commentOpsSince(fake, from); got != "list,create,delete" {
		t.Fatalf("retry must list, then swap create-then-delete, got [%s]", got)
	}
	if n := len(fake.Comments(42)); n != 1 {
		t.Fatalf("retry must leave exactly one comment, got %d", n)
	}
}

// TestPostOrUpdateComment_DeleteFailureForcesSweep pins the duplicate-cleanup
// guarantee behind create-before-delete: when the post-create DELETE of the
// prior comment fails (non-404), the cache entry must be dropped so the NEXT
// post takes the list-based slow path and sweeps the orphan — a hot cache
// would short-circuit "unchanged" forever and the duplicate would never go.
func TestPostOrUpdateComment_DeleteFailureForcesSweep(t *testing.T) {
	var failDelete atomic.Bool
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	fake.SetHook(failMethod("DeleteComment", &failDelete, errors.New("500 internal server error")))
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})
	ctx := context.Background()

	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body 1"); err != nil {
		t.Fatalf("first post: %v", err)
	}

	// Fast-path swap whose post-create delete fails: tolerated (fresh comment
	// is live), but the cache must be cleared.
	failDelete.Store(true)
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body 2"); err != nil {
		t.Fatalf("second post must tolerate the delete failure: %v", err)
	}
	failDelete.Store(false)
	listsBefore := fake.Calls("ListComments")

	// Same body again: a hot cache would skip silently; the cleared cache
	// must force the list-based slow path that sweeps duplicates.
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "body 2"); err != nil {
		t.Fatalf("third post: %v", err)
	}
	if lists := fake.Calls("ListComments"); lists != listsBefore+1 {
		t.Fatalf("delete failure must force the next post through the slow-path sweep; lists %d → %d", listsBefore, lists)
	}
}

// TestPostOrUpdateComment_SlowPathDeleteFailureTolerated pins the slow-path
// half of the tolerance contract: once the fresh comment is created, a failed
// sweep-delete must NOT fail the delivery (the verdict is live — an error
// would roll back the admission mark and re-run the whole analysis just to
// clean a duplicate). The cache is cleared instead, so the next post re-lists
// and finishes the sweep.
func TestPostOrUpdateComment_SlowPathDeleteFailureTolerated(t *testing.T) {
	var failDelete atomic.Bool
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	// One pre-existing marker comment with a DIFFERENT body → the slow path
	// swaps: create fresh, then sweep this one.
	fake.AddComment(42, forgetest.DefaultLogin, "<!-- flux-ai-bridge:apps/api -->\nold body")
	fake.SetHook(failMethod("DeleteComment", &failDelete, errors.New("500 internal server error")))
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})
	ctx := context.Background()

	failDelete.Store(true)
	// Cold cache → slow path → create ok, sweep-delete fails → tolerated.
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "new body"); err != nil {
		t.Fatalf("slow-path delete failure must be tolerated (verdict is live): %v", err)
	}
	failDelete.Store(false)
	listsBefore := fake.Calls("ListComments")
	// Cache was cleared → the next post re-lists and completes the sweep.
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "new body"); err != nil {
		t.Fatalf("follow-up post: %v", err)
	}
	if lists := fake.Calls("ListComments"); lists != listsBefore+1 {
		t.Fatalf("cleared cache must force a re-list on the next post; lists %d → %d", listsBefore, lists)
	}
}

// TestPostOrUpdateCommentKeyed_ColdCacheHonorsEmbeddedKey pins the cold-cache
// half of the stability-key contract: after a cache loss (restart, or the
// deliberate clear following a delete failure), the slow path must recover
// the key from the comment's own hidden marker — an unchanged STATE with
// re-worded LLM prose must NOT swap the comment, while a changed state must.
func TestPostOrUpdateCommentKeyed_ColdCacheHonorsEmbeddedKey(t *testing.T) {
	marker := "<!-- flux-ai-bridge:flux-system/podinfo -->"
	sum := sha256.Sum256([]byte(marker + "\nstable state A"))
	keyMarker := "<!-- flux-ai-bridge-key:" + hex.EncodeToString(sum[:]) + " -->"
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	// The PR carries a comment posted under state A with "wording one".
	fake.AddComment(42, forgetest.DefaultLogin, marker+"\n"+keyMarker+"\nwording one")
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})
	ctx := context.Background()

	// Cold cache, same stability key, different prose → keep the comment.
	if err := c.PostOrUpdateCommentKeyed(ctx, "owner", "repo", "flux-system", "podinfo", 42, "wording two (re-worded)", "stable state A"); err != nil {
		t.Fatalf("keyed post: %v", err)
	}
	if created, deleted := fake.Calls("CreateComment") != 0, fake.Calls("DeleteComment") != 0; created || deleted {
		t.Fatalf("unchanged state must not swap on a cold cache; created=%v deleted=%v", created, deleted)
	}

	// Changed state → swap (create-before-delete).
	if err := c.PostOrUpdateCommentKeyed(ctx, "owner", "repo", "flux-system", "podinfo", 42, "wording three", "different state B"); err != nil {
		t.Fatalf("changed-state post: %v", err)
	}
	if created, deleted := fake.Calls("CreateComment") != 0, fake.Calls("DeleteComment") != 0; !created || !deleted {
		t.Fatalf("changed state must swap; created=%v deleted=%v", created, deleted)
	}
}
