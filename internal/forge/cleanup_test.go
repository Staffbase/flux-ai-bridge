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
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/staffbase/flux-ai-bridge/internal/fetchcache"
	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/forgetest"
)

// errBadGateway stands for a 5xx answer from the forge.
var errBadGateway = errors.New("502 Bad Gateway")

// failDeletes makes every DeleteComment on fake fail with a 5xx while fail
// is set.
func failDeletes(fake *forgetest.FakeDriver, fail *atomic.Bool) {
	fake.SetHook(func(_ context.Context, c forgetest.Call) error {
		if c.Method == "DeleteComment" && fail.Load() {
			return errBadGateway
		}
		return nil
	})
}

// A comment ID that left the cache (in-memory restart, or the Redis backstop
// expiring it) must not strand a stale verdict: RemoveComment finds the
// scope's comment by listing once, deletes only that one, and records "no
// comment" so later healthy events cost no API call. A later post replaces
// that record, and removal goes back to deleting by ID.
func TestRemoveComment_ColdCacheFindsScopedComment(t *testing.T) {
	ctx := context.Background()
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	poster := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})
	if err := poster.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "failing"); err != nil {
		t.Fatalf("post api: %v", err)
	}
	if err := poster.PostOrUpdateComment(ctx, "owner", "repo", "apps", "web", 42, "other scope"); err != nil {
		t.Fatalf("post web: %v", err)
	}

	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)}) // cache lost
	if err := c.RemoveComment(ctx, "owner", "repo", "apps", "api", 42); err != nil {
		t.Fatalf("RemoveComment: %v", err)
	}
	live := fake.Comments(42)
	if len(live) != 1 {
		t.Fatalf("want only the other scope's comment left, got %v", live)
	}
	for _, cm := range live {
		if !strings.HasSuffix(cm.Body, "other scope") {
			t.Fatalf("removed the wrong scope's comment; left: %q", cm.Body)
		}
	}
	lists, deletes := fake.Calls("ListComments"), fake.Calls("DeleteComment")

	if err := c.RemoveComment(ctx, "owner", "repo", "apps", "api", 42); err != nil {
		t.Fatalf("second RemoveComment: %v", err)
	}
	if fake.Calls("ListComments") != lists || fake.Calls("DeleteComment") != deletes {
		t.Fatalf("a recorded 'no comment' must skip the lookup: lists %d→%d, deletes %d→%d",
			lists, fake.Calls("ListComments"), deletes, fake.Calls("DeleteComment"))
	}

	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "failing again"); err != nil {
		t.Fatalf("re-post: %v", err)
	}
	lists = fake.Calls("ListComments")
	if err := c.RemoveComment(ctx, "owner", "repo", "apps", "api", 42); err != nil {
		t.Fatalf("RemoveComment after re-post: %v", err)
	}
	if live := fake.Comments(42); len(live) != 1 || fake.Calls("ListComments") != lists {
		t.Fatalf("after a re-post, removal must delete by the recorded ID without listing: live=%v lists %d→%d", live, lists, fake.Calls("ListComments"))
	}
}

// A cancellation landing after the create of a swap (a shutdown
// mid-delivery) must not leave the superseded comment on the PR, and the
// fresh comment is still recorded.
func TestPostOrUpdateComment_SwapCleanupSurvivesCancellation(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	cache := fetchcache.NewLRU(64)
	c := newTestCommenter(fake, forge.Options{Cache: cache})

	if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "apps", "api", 42, "state A"); err != nil {
		t.Fatalf("first post: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Like an HTTP client, every call bound to a cancelled context fails.
	// Cancel while the predecessor's delete is in flight, and hold it long
	// enough that a call bound to the cancelled context fails instead of
	// completing.
	fake.SetHook(func(callCtx context.Context, call forgetest.Call) error {
		if call.Method == "DeleteComment" {
			cancel()
			select {
			case <-callCtx.Done():
			case <-time.After(50 * time.Millisecond):
			}
		}
		return callCtx.Err()
	})
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "state B"); err != nil {
		t.Fatalf("swap: %v", err)
	}

	fake.SetHook(nil)
	live := fake.Comments(42)
	if len(live) != 1 {
		t.Fatalf("PR must keep exactly one bridge comment after the swap, got %d: %v", len(live), live)
	}
	for _, cm := range live {
		if !strings.HasSuffix(cm.Body, "state B") {
			t.Fatalf("surviving comment is the superseded one: %q", cm.Body)
		}
	}
	lists := fake.Calls("ListComments")
	if !c.CommentCurrent(context.Background(), "owner", "repo", "apps", "api", 42, "state B") {
		t.Fatalf("the fresh comment must be recorded after the cleanup (list calls so far: %d)", lists)
	}
}

// A replica that dies between creating the fresh comment and deleting its
// predecessor must not leave a cache record saying the swap finished: the next
// post (from any replica sharing the cache) must sweep the leftover instead of
// skipping the unchanged state.
func TestPostOrUpdateComment_CrashMidSwapIsSweptByNextPost(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	cache := newMapCache(nil)
	c := newTestCommenter(fake, forge.Options{Cache: cache})
	if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "apps", "api", 42, "state A"); err != nil {
		t.Fatalf("first post: %v", err)
	}

	// Capture what the shared cache and the PR hold at the moment the
	// predecessor's delete goes out — the state a crash right then leaves.
	var mu sync.Mutex
	var cacheAtCrash map[string][]byte
	var liveAtCrash []forge.Comment
	fake.SetHook(func(_ context.Context, call forgetest.Call) error {
		if call.Method == "DeleteComment" {
			mu.Lock()
			defer mu.Unlock()
			cacheAtCrash = cache.snapshot()
			liveAtCrash = fake.Comments(42)
		}
		return nil
	})
	if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "apps", "api", 42, "state B"); err != nil {
		t.Fatalf("swap: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(liveAtCrash) != 2 {
		t.Fatalf("want both comments live when the delete goes out, got %v", liveAtCrash)
	}

	// Restart: the PR still has both comments, the cache what it had then.
	// Re-adding them oldest first gives them their IDs back, which the
	// cache record names.
	after := forgetest.NewFakeDriver(forgetest.Seed{})
	for _, cm := range liveAtCrash {
		if id := after.AddComment(42, forgetest.DefaultLogin, cm.Body); id != cm.ID {
			t.Fatalf("restored comment got ID %d, want %d", id, cm.ID)
		}
	}
	restarted := newTestCommenter(after, forge.Options{Cache: newMapCache(cacheAtCrash)})
	if err := restarted.PostOrUpdateComment(context.Background(), "owner", "repo", "apps", "api", 42, "state B"); err != nil {
		t.Fatalf("post after restart: %v", err)
	}
	live := after.Comments(42)
	if len(live) != 1 {
		t.Fatalf("the superseded comment survived the restart: %d comments left: %v", len(live), live)
	}
	for _, cm := range live {
		if !strings.HasSuffix(cm.Body, "state B") {
			t.Fatalf("surviving comment is the superseded one: %q", cm.Body)
		}
	}
}

// When the cache is cold and the newest comment is already current, a failed
// delete of an older duplicate must not fail the delivery (the verdict is
// live) — but the cache stays cold, so the next post re-lists and sweeps.
func TestPostOrUpdateComment_CurrentCommentDuplicateDeleteTolerated(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	var failDel atomic.Bool
	failDeletes(fake, &failDel)
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})

	// Seed two identical bridge comments via a cache-less commenter.
	seed := newTestCommenter(fake, forge.Options{KeepCommentHistory: true})
	for range 2 {
		if err := seed.PostOrUpdateComment(context.Background(), "owner", "repo", "apps", "api", 42, "state A"); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	failDel.Store(true)
	if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "apps", "api", 42, "state A"); err != nil {
		t.Fatalf("a failed duplicate delete must be tolerated: %v", err)
	}

	failDel.Store(false)
	lists := fake.Calls("ListComments")
	if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "apps", "api", 42, "state A"); err != nil {
		t.Fatalf("follow-up post: %v", err)
	}
	if got := fake.Calls("ListComments"); got != lists+1 {
		t.Fatalf("cache must stay cold after a failed sweep so the next post re-lists; lists %d → %d", lists, got)
	}
	if live := fake.Comments(42); len(live) != 1 {
		t.Fatalf("follow-up post must sweep the duplicate; %d comments left", len(live))
	}
}

// A body over GitHub's limit is truncated before posting instead of being
// rejected (422) on every attempt: marker and key header kept, cut on a line
// break, an open code fence closed, and a note appended.
func TestPostOrUpdateComment_TruncatesOversizedBody(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})

	body := "## Resource Status\n```\n" + strings.Repeat("a long log line that keeps going\n", 3000)
	if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "apps", "api", 42, body); err != nil {
		t.Fatalf("post: %v", err)
	}
	live := fake.Comments(42)
	if len(live) != 1 {
		t.Fatalf("want one comment, got %d", len(live))
	}
	for _, cm := range live {
		posted := cm.Body
		if n := len([]rune(posted)); n > 65536 {
			t.Fatalf("posted body has %d characters, over GitHub's 65536 limit", n)
		}
		if !strings.HasPrefix(posted, "<!-- flux-ai-bridge:apps/api -->\n<!-- flux-ai-bridge-key:") {
			t.Fatalf("marker/key header lost: %q", posted[:80])
		}
		if !strings.Contains(posted, "Comment truncated") {
			t.Fatal("truncation note missing")
		}
		if strings.Count(posted, "```")%2 != 0 {
			t.Fatal("truncation left a code fence open")
		}
		kept := posted[:strings.Index(posted, "\n\n*Comment truncated")]
		if kept = strings.TrimSuffix(kept, "\n```"); !strings.HasSuffix(kept, "keeps going") {
			t.Fatalf("cut did not land on a line break; kept text ends %q", kept[len(kept)-20:])
		}
	}
}

// A cut inside a four-backtick or tilde block is closed with the matching
// delimiter, so the truncation note renders as text, not code.
func TestPostOrUpdateComment_TruncationClosesMatchingFence(t *testing.T) {
	for name, fence := range map[string]string{"four backticks": "````", "tildes": "~~~"} {
		t.Run(name, func(t *testing.T) {
			fake := forgetest.NewFakeDriver(forgetest.Seed{})
			c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})
			body := "## Logs\n" + fence + "\n```\n" + strings.Repeat("a long log line that keeps going\n", 3000)
			if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "apps", "api", 42, body); err != nil {
				t.Fatalf("post: %v", err)
			}
			for _, cm := range fake.Comments(42) {
				kept := cm.Body[:strings.Index(cm.Body, "\n\n*Comment truncated")]
				if !strings.HasSuffix(kept, "keeps going\n"+fence) {
					t.Fatalf("open %s block not closed with %q; kept text ends %q", name, fence, kept[len(kept)-30:])
				}
			}
		})
	}
}

// Two bridges (different clusters, different INSTANCE_IDs) reporting on the
// same repo with a same-named Kustomization must each manage only their own
// comment: a state change on one never swaps or deletes the other's.
func TestPostOrUpdateComment_InstancesKeepSeparateComments(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	east := newTestCommenter(fake, forge.Options{InstanceID: "east"})
	west := newTestCommenter(fake, forge.Options{InstanceID: "west"})
	ctx := context.Background()

	for _, step := range []struct {
		c    *forge.Commenter
		body string
	}{{east, "east: state A"}, {west, "west: state A"}, {east, "east: state B"}} {
		if err := step.c.PostOrUpdateComment(ctx, "owner", "repo", "flux-system", "apps", 42, step.body); err != nil {
			t.Fatalf("post %q: %v", step.body, err)
		}
	}
	var bodies []string
	for _, cm := range fake.Comments(42) {
		bodies = append(bodies, cm.Body)
	}
	if len(bodies) != 2 {
		t.Fatalf("want one comment per instance, got %d: %v", len(bodies), bodies)
	}
	joined := strings.Join(bodies, "\n====\n")
	for _, want := range []string{
		"<!-- flux-ai-bridge@east:flux-system/apps -->", "east: state B",
		"<!-- flux-ai-bridge@west:flux-system/apps -->", "west: state A",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing %q in comments:\n%s", want, joined)
		}
	}
}
