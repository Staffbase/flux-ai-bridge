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
	"sync/atomic"
	"testing"

	"github.com/staffbase/flux-ai-bridge/internal/fetchcache"
	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/forgetest"
)

// deletedCommentPR is PR #42 on a fake forge whose bridge comment can be
// deleted by someone else: comments get increasing IDs, and a deleted one
// is not found, like on GitHub.
type deletedCommentPR struct {
	fake *forgetest.FakeDriver
	// failGets, when set, fails every single-comment read with a 5xx.
	failGets atomic.Bool
}

func newDeletedCommentPR(t *testing.T) (*deletedCommentPR, *forge.Commenter) {
	t.Helper()
	pr := &deletedCommentPR{fake: forgetest.NewFakeDriver(forgetest.Seed{})}
	pr.fake.SetHook(func(_ context.Context, c forgetest.Call) error {
		if c.Method == "GetComment" && pr.failGets.Load() {
			return errBadGateway
		}
		return nil
	})
	return pr, newTestCommenter(pr.fake, forge.Options{Cache: fetchcache.NewLRU(64)})
}

// deleteAll removes every comment, as a person deleting the bridge's comment
// on GitHub would; the commenter's record still names it.
func (pr *deletedCommentPR) deleteAll() {
	for _, c := range pr.fake.Comments(42) {
		pr.fake.DropComment(c.ID)
	}
}

// counts returns how many comments were created and how many single-comment
// reads were made.
func (pr *deletedCommentPR) counts() (created, gets int) {
	return pr.fake.Calls("CreateComment"), pr.fake.Calls("GetComment")
}

func postFirst(t *testing.T, c *forge.Commenter) {
	t.Helper()
	if err := c.PostOrUpdateCommentKeyed(context.Background(), "owner", "repo", "flux-system", "podinfo", 42, "❌ failing", "state A"); err != nil {
		t.Fatalf("first post: %v", err)
	}
}

// A comment deleted on GitHub must not count as current just because the
// record of the last delivery still matches the state: otherwise the PR keeps
// its verdict label with no comment until the state changes. The delivery
// that follows posts it again without asking GitHub a second time, because
// the record was dropped.
func TestCommentCurrent_DeletedCommentIsPostedAgain(t *testing.T) {
	pr, c := newDeletedCommentPR(t)
	ctx := context.Background()
	postFirst(t, c)
	if !c.CommentCurrent(ctx, "owner", "repo", "flux-system", "podinfo", 42, "state A") {
		t.Fatal("precondition: the delivered comment is current")
	}

	pr.deleteAll()
	_, getsBefore := pr.counts()
	if c.CommentCurrent(ctx, "owner", "repo", "flux-system", "podinfo", 42, "state A") {
		t.Fatal("a deleted comment must not count as current")
	}
	if err := c.PostOrUpdateCommentKeyed(ctx, "owner", "repo", "flux-system", "podinfo", 42, "❌ failing, re-worded", "state A"); err != nil {
		t.Fatalf("delivery: %v", err)
	}
	created, gets := pr.counts()
	if created != 2 {
		t.Errorf("want the deleted comment posted again, created=%d", created)
	}
	if gets-getsBefore != 1 {
		t.Errorf("want one lookup (the record is dropped after the 404), got %d", gets-getsBefore)
	}
}

// Only a 404 means the comment is gone. Any other failure to read it keeps
// trusting the record, so a GitHub hiccup doesn't re-run the analysis and
// repost an unchanged state, on either path.
func TestCommentCurrent_ReadFailureKeepsComment(t *testing.T) {
	pr, c := newDeletedCommentPR(t)
	ctx := context.Background()
	postFirst(t, c)
	pr.failGets.Store(true)

	if !c.CommentCurrent(ctx, "owner", "repo", "flux-system", "podinfo", 42, "state A") {
		t.Fatal("a failed read must keep the comment current")
	}
	if err := c.PostOrUpdateCommentKeyed(ctx, "owner", "repo", "flux-system", "podinfo", 42, "❌ failing, re-worded", "state A"); err != nil {
		t.Fatalf("delivery: %v", err)
	}
	if created, _ := pr.counts(); created != 1 {
		t.Errorf("a failed read must not repost, created=%d", created)
	}
}

// A delivery for an unchanged state whose comment was deleted on GitHub posts
// it again instead of skipping on the record, also when CommentCurrent wasn't
// asked first.
func TestPostOrUpdateCommentKeyed_RepostsDeletedComment(t *testing.T) {
	pr, c := newDeletedCommentPR(t)
	ctx := context.Background()
	postFirst(t, c)

	pr.deleteAll()
	if err := c.PostOrUpdateCommentKeyed(ctx, "owner", "repo", "flux-system", "podinfo", 42, "❌ failing, re-worded", "state A"); err != nil {
		t.Fatalf("second post: %v", err)
	}
	if created, live := pr.fake.Calls("CreateComment"), pr.fake.Comments(42); created != 2 || len(live) != 1 {
		t.Fatalf("want the deleted comment posted again: created=%d live=%d", created, len(live))
	}
}

// A changed state swaps without looking the old comment up first: the lookup
// is only for the unchanged-state skip.
func TestPostOrUpdateCommentKeyed_ChangedStateSkipsLookup(t *testing.T) {
	pr, c := newDeletedCommentPR(t)
	postFirst(t, c)
	if err := c.PostOrUpdateCommentKeyed(context.Background(), "owner", "repo", "flux-system", "podinfo", 42, "✅ fixed", "state B"); err != nil {
		t.Fatalf("swap: %v", err)
	}
	if created, gets := pr.counts(); created != 2 || gets != 0 {
		t.Errorf("want a swap without a lookup, created=%d gets=%d", created, gets)
	}
}
