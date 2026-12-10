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
	"sync/atomic"
	"testing"
	"time"

	"github.com/staffbase/flux-ai-bridge/internal/fetchcache"
	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/forgetest"
)

// flakyCache is an in-memory cache whose Delete and Put can be made to fail,
// standing for a Redis that errors between two commands.
type flakyCache struct {
	fetchcache.Cache
	failDelete atomic.Bool
	failPut    atomic.Bool
}

func (c *flakyCache) Delete(ctx context.Context, key string) error {
	if c.failDelete.Load() {
		return errors.New("backend unavailable")
	}
	return c.Cache.Delete(ctx, key)
}

func (c *flakyCache) Put(ctx context.Context, key string, value []byte, ttl time.Duration) {
	if c.failPut.Load() {
		return
	}
	c.Cache.Put(ctx, key, value, ttl)
}

// If the comment record can't be dropped before a swap, the swap must not
// run: with the old record left in place, a failed delete of the superseded
// comment leaves two verdicts on the PR, and a later post of the old state
// trusts the record, skips, and never sweeps the newer comment.
func TestPostOrUpdateComment_UnconfirmedRecordDropSkipsTheSwap(t *testing.T) {
	ctx := context.Background()
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	var failDel atomic.Bool
	failDeletes(fake, &failDel)
	cache := &flakyCache{Cache: fetchcache.NewLRU(64)}
	c := newTestCommenter(fake, forge.Options{Cache: cache})
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "state A"); err != nil {
		t.Fatalf("post A: %v", err)
	}

	cache.failDelete.Store(true)
	failDel.Store(true)
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "state B"); err == nil {
		t.Error("post B with an unconfirmed record drop returned nil; want an error so the event retries")
	}

	cache.failDelete.Store(false)
	failDel.Store(false)
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "state A"); err != nil {
		t.Fatalf("post A again: %v", err)
	}
	live := fake.Comments(42)
	if len(live) != 1 {
		t.Fatalf("want one comment (state A), got %d: %v", len(live), live)
	}
	for _, cm := range live {
		if !strings.HasSuffix(cm.Body, "state A") {
			t.Fatalf("live comment = %q, want state A", cm.Body)
		}
	}
}

// A removal whose "no comment" record doesn't land must not leave the old
// record behind: a later post of the removed state would trust it and skip,
// leaving the PR with no comment at all.
func TestRemoveComment_UnrecordedRemovalDoesNotStrandTheOldRecord(t *testing.T) {
	ctx := context.Background()
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	cache := &flakyCache{Cache: fetchcache.NewLRU(64)}
	c := newTestCommenter(fake, forge.Options{Cache: cache})
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "failing"); err != nil {
		t.Fatalf("post: %v", err)
	}

	cache.failPut.Store(true)
	if err := c.RemoveComment(ctx, "owner", "repo", "apps", "api", 42); err != nil {
		t.Fatalf("RemoveComment: %v", err)
	}
	cache.failPut.Store(false)

	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "failing"); err != nil {
		t.Fatalf("re-post: %v", err)
	}
	if live := fake.Comments(42); len(live) != 1 {
		t.Fatalf("want the re-posted comment on the PR, got %d comments", len(live))
	}
}
