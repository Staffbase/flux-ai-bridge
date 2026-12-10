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

package github_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/forgetest"
)

// The shared code's tests run on forgetest.FakeDriver. These run it on the
// GitHub driver against fakeGitHub, to show the two fit together over HTTP.

func newIntegration(t *testing.T, seed forgetest.Seed) (*forgetest.FakeDriver, *forge.Commenter) {
	t.Helper()
	fake := forgetest.NewFakeDriver(seed)
	_, d := newFakeGitHub(t, fake)
	return fake, forge.NewCommenter(d, forge.Options{})
}

func commentBodies(fake *forgetest.FakeDriver, pr int) []string {
	var out []string
	for _, c := range fake.Comments(pr) {
		out = append(out, c.Body)
	}
	return out
}

// A changed verdict replaces the scope's comment, a human's comment is left
// alone, and removal deletes the bridge's comment.
func TestIntegration_CommentPostSwapRemove(t *testing.T) {
	ctx := context.Background()
	fake, c := newIntegration(t, forgetest.Seed{})
	fake.AddComment(42, "", "a human's comment")

	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "flux-system", "apps", 42, "first verdict"); err != nil {
		t.Fatalf("first post: %v", err)
	}
	if err := c.PostOrUpdateComment(ctx, "owner", "repo", "flux-system", "apps", 42, "second verdict"); err != nil {
		t.Fatalf("second post: %v", err)
	}
	got := commentBodies(fake, 42)
	if len(got) != 2 || got[0] != "a human's comment" || !strings.Contains(got[1], "second verdict") {
		t.Fatalf("comments after the swap = %q; want the human's and the second verdict", got)
	}
	for _, c := range fake.Comments(42)[1:] {
		if c.Author != forgetest.DefaultLogin {
			t.Errorf("bridge comment authored by %q; want %q", c.Author, forgetest.DefaultLogin)
		}
	}

	if err := c.RemoveComment(ctx, "owner", "repo", "flux-system", "apps", 42); err != nil {
		t.Fatalf("RemoveComment: %v", err)
	}
	if got := commentBodies(fake, 42); !slices.Equal(got, []string{"a human's comment"}) {
		t.Errorf("comments after removal = %q; want only the human's", got)
	}
}

// Outcome labels follow the verdict, labels the bridge doesn't own stay, and
// a label name with a "/" survives the trip through the URL.
func TestIntegration_LabelsFollowTheOutcome(t *testing.T) {
	ctx := context.Background()
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	_, d := newFakeGitHub(t, fake)
	c := forge.NewCommenter(d, forge.Options{PRLabelSuccess: "flux/ok", PRLabelFailure: "flux/failed"})
	fake.SetLabels(42, "team/apps")
	fake.SetPRHead(42, "head1")

	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "head1", forge.OutcomeFailure); err != nil {
		t.Fatalf("SetPRLabels(failure): %v", err)
	}
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "head1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("SetPRLabels(success): %v", err)
	}
	if got, want := fake.Labels(42), []string{"team/apps", "flux/ok"}; !slices.Equal(got, want) {
		t.Errorf("labels = %v; want %v", got, want)
	}
}

// A merge commit's PR is found through its second parent, and only when the
// PR's head is part of the deployed revision.
func TestIntegration_FindsPRThroughMergeCommit(t *testing.T) {
	_, c := newIntegration(t, forgetest.Seed{
		DefaultBranch: "main",
		Branches:      map[string]string{"main": "base"},
		Parents: map[string][]string{
			"merge":    {"base", "feature1"},
			"feature1": {"base"},
		},
		PRs: []forgetest.SeedPR{{
			PRInfo:  forge.PRInfo{Number: 99, State: "open", HeadSHA: "feature1", BaseSHA: "base"},
			Commits: []string{"feature1"},
		}},
	})

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", "merge")
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if len(prs) != 1 || prs[0].Number != 99 || prs[0].HeadSHA != "feature1" {
		t.Fatalf("FindPRsForCommit = %+v; want [PR#99 at feature1]", prs)
	}
}

// GitHub's secondary rate limit reaches the caller as a forge rate-limit
// error that keeps GitHub's Retry-After.
func TestIntegration_RateLimitKeepsRetryAfter(t *testing.T) {
	fake, c := newIntegration(t, forgetest.Seed{})
	fake.SetHook(func(_ context.Context, call forgetest.Call) error {
		if call.Method == "CreateComment" {
			return &forge.RateLimitError{RetryAfter: 2 * time.Minute, Err: errors.New("secondary rate limit")}
		}
		return nil
	})

	err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "flux-system", "apps", 42, "verdict")
	if !forge.IsRateLimit(err) {
		t.Fatalf("PostOrUpdateComment = %v; want a rate-limit error", err)
	}
	if got := forge.RateLimitCooldown(err); got != 2*time.Minute {
		t.Errorf("RateLimitCooldown = %v; want 2m", got)
	}
}
