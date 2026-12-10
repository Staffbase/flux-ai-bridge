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
	"slices"
	"sync/atomic"
	"testing"

	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/forgetest"
)

// identityPR puts two comments with the same scoped marker on PR 42, one by
// another App and one by the bridge, and fails Identity while fail is set.
// It returns the fake, the bridge's comment ID and a reader for the IDs of
// deleted comments.
func identityPR(fail *atomic.Bool) (*forgetest.FakeDriver, int64, func() []int64) {
	const marker = "<!-- flux-ai-bridge:flux-system/podinfo -->\n"
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	fake.AddComment(42, "other-app[bot]", marker+"copied by another app")
	own := fake.AddComment(42, forgetest.DefaultLogin, marker+"old text")
	fake.SetHook(func(_ context.Context, c forgetest.Call) error {
		if c.Method == "Identity" && fail.Load() {
			return errors.New("boom")
		}
		return nil
	})
	return fake, own, func() []int64 {
		var ids []int64
		for _, c := range fake.Log() {
			if c.Method == "DeleteComment" {
				ids = append(ids, c.ID)
			}
		}
		return slices.Sorted(slices.Values(ids))
	}
}

// With the App's identity known, a comment from another App that copied the
// bridge's marker is not the bridge's: replacing the bridge's comment must
// leave it alone.
func TestResolveAppIdentity_OtherAppsCommentIsNotTheBridges(t *testing.T) {
	var fail atomic.Bool
	fake, own, deleted := identityPR(&fail)
	c := newTestCommenter(fake, forge.Options{})
	ctx := context.Background()

	if err := c.ResolveIdentity(ctx); err != nil {
		t.Fatalf("ResolveIdentity: %v", err)
	}
	if got := c.BotLogin(); got != forgetest.DefaultLogin {
		t.Errorf("BotLogin = %q, want %s", got, forgetest.DefaultLogin)
	}
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "flux-system", "podinfo", 42, "new text"); err != nil {
		t.Fatalf("PostOrUpdateComment: %v", err)
	}
	if got := deleted(); !slices.Equal(got, []int64{own}) {
		t.Errorf("deleted comments = %v, want only the bridge's [%d]", got, own)
	}
}

// While the App's identity is unknown (the lookup keeps failing), the bridge
// can't tell its own marker comments from another App's copies, so it edits
// and deletes none: the post fails and the event retries.
func TestResolveAppIdentity_UnknownIdentityTouchesNoComments(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	fake, _, deleted := identityPR(&fail)
	c := newTestCommenter(fake, forge.Options{})
	ctx := context.Background()

	if err := c.ResolveIdentity(ctx); err == nil {
		t.Fatal("ResolveIdentity: want an error for a failed lookup")
	}
	if got := c.BotLogin(); got != "" {
		t.Errorf("BotLogin after a failed lookup = %q, want empty", got)
	}
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "flux-system", "podinfo", 42, "new text"); err == nil {
		t.Fatal("PostOrUpdateComment with the App identity unknown returned nil; want an error so the event retries")
	}
	if err := c.RemoveComment(ctx, "owner", "repo", "flux-system", "podinfo", 42); err == nil {
		t.Fatal("RemoveComment with the App identity unknown returned nil; want an error")
	}
	if got := deleted(); len(got) != 0 {
		t.Errorf("deleted comments = %v, want none while the App identity is unknown", got)
	}
	if n := fake.Calls("CreateComment"); n != 0 {
		t.Errorf("comments created = %d, want none while the App identity is unknown", n)
	}
}

// A failed startup lookup is not final: the next comment operation retries
// it, and once it answers, only the bridge's own comment is replaced.
func TestResolveAppIdentity_RetriedOnUse(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	fake, own, deleted := identityPR(&fail)
	c := newTestCommenter(fake, forge.Options{})
	ctx := context.Background()
	if err := c.ResolveIdentity(ctx); err == nil {
		t.Fatal("ResolveIdentity: want an error for a failed lookup")
	}

	fail.Store(false)
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "flux-system", "podinfo", 42, "new text"); err != nil {
		t.Fatalf("PostOrUpdateComment: %v", err)
	}
	if got := c.BotLogin(); got != forgetest.DefaultLogin {
		t.Errorf("BotLogin after the retried lookup = %q, want %s", got, forgetest.DefaultLogin)
	}
	if got := deleted(); !slices.Equal(got, []int64{own}) {
		t.Errorf("deleted comments = %v, want only the bridge's [%d]", got, own)
	}
}
