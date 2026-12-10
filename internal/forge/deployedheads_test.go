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
	"time"

	"github.com/staffbase/flux-ai-bridge/internal/fetchcache"
	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/forgetest"
)

func prNumbers(prs []forge.PRInfo) []int {
	var out []int
	for _, pr := range prs {
		out = append(out, pr.Number)
	}
	return out
}

// headPR is a PR with the given state and head whose branch contains commits.
func headPR(number int, state, head string, commits ...string) forgetest.SeedPR {
	return forgetest.SeedPR{PRInfo: forge.PRInfo{Number: number, State: state, HeadSHA: head}, Commits: commits}
}

// A dev-branch merge commit brings in the tip of a PR's branch. GitHub also
// returns, for that tip, the PRs stacked on the branch (their heads contain
// it), but their own changes are not merged, so they must not be judged at
// this revision. The PR merged through its own head is confirmed without a
// compare call.
func TestFindPRsForCommit_DropsStackedPRs(t *testing.T) {
	const mergeSHA, parentTip, childTip, grandchildTip = "merge0001", "parent01", "child001", "grand001"
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Parents: map[string][]string{
			mergeSHA: {"dev0000", parentTip},
			// The stack: child on parent, grandchild on child. Neither of
			// their heads is part of mergeSHA.
			childTip:      {parentTip},
			grandchildTip: {childTip},
		},
		PRs: []forgetest.SeedPR{
			headPR(1, "open", parentTip, parentTip),
			headPR(2, "open", childTip, parentTip, childTip),
			headPR(3, "open", grandchildTip, parentTip, childTip, grandchildTip),
		},
	})
	c := newTestCommenter(fake, forge.Options{})

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", mergeSHA)
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if got := prNumbers(prs); len(got) != 1 || got[0] != 1 {
		t.Fatalf("PR numbers = %v, want [1]: the stacked PRs #2 and #3 aren't deployed", got)
	}
	if n := fake.Calls("IsAncestor"); n != 2 {
		t.Errorf("compare calls = %d, want 2 (one per stacked PR, none for the merged head)", n)
	}
}

// A PR head that isn't the looked-up commit is kept exactly when it is part
// of the revision. Merged and closed PRs aren't checked.
func TestFindPRsForCommit_KeepsOnlyHeadsInTheRevision(t *testing.T) {
	const sha, head = "deployed1", "prhead09"
	for _, tc := range []struct {
		status string
		keep   bool
		// history places head relative to sha. sha's own parent is "older",
		// so the parent walk doesn't see head and a compare call is needed.
		history func(f *forgetest.FakeDriver)
	}{
		{status: "ahead", keep: true, history: func(f *forgetest.FakeDriver) {
			f.SetParents("older", head) // head is an ancestor of the revision
		}},
		{status: "identical", keep: true, history: func(f *forgetest.FakeDriver) {
			f.SetBranch(head, sha) // same commit under another spelling
		}},
		{status: "behind", keep: false, history: func(f *forgetest.FakeDriver) {
			f.SetParents(head, sha) // a push the revision doesn't have yet
		}},
		{status: "diverged", keep: false, history: func(f *forgetest.FakeDriver) {
			f.SetParents(head, "older") // a force-push away from the revision
		}},
	} {
		t.Run(tc.status, func(t *testing.T) {
			fake := forgetest.NewFakeDriver(forgetest.Seed{
				Parents: map[string][]string{sha: {"older"}},
				PRs: []forgetest.SeedPR{
					headPR(9, "open", head, sha),
					{PRInfo: forge.PRInfo{Number: 10, State: "closed", Merged: true, HeadSHA: "merged10"}, Commits: []string{sha}},
					headPR(11, "closed", "closed11", sha),
				},
			})
			tc.history(fake)
			c := newTestCommenter(fake, forge.Options{})

			prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", sha)
			if err != nil {
				t.Fatalf("FindPRsForCommit: %v", err)
			}
			want := []int{10, 11}
			if tc.keep {
				want = []int{9, 10, 11}
			}
			if got := prNumbers(prs); !slices.Equal(got, want) {
				t.Fatalf("PR numbers = %v, want %v", got, want)
			}
			if n := fake.Calls("IsAncestor"); n != 1 {
				t.Errorf("compare calls = %d, want 1 (only the open PR)", n)
			}
		})
	}
}

// A compare that fails drops the PR for this lookup, and the result isn't
// cached, so the next event checks again. The answer, once known, is cached:
// a later resolution of the same revision doesn't compare again.
func TestFindPRsForCommit_HeadCheckFailureIsRetriedAndAnswerCached(t *testing.T) {
	const sha, head = "deployed1", "prhead09"
	var broken atomic.Bool
	broken.Store(true)
	// head is an ancestor of sha, but not one the parent walk visits.
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Parents: map[string][]string{sha: {"older"}, "older": {head}},
		PRs:     []forgetest.SeedPR{headPR(9, "open", head, sha)},
	})
	fake.SetHook(func(_ context.Context, call forgetest.Call) error {
		if call.Method == "IsAncestor" && broken.Load() {
			return errors.New("502 Bad Gateway")
		}
		return nil
	})
	cache := fetchcache.NewLRU(64)
	c := newTestCommenter(fake, forge.Options{Cache: cache})
	ctx := context.Background()

	prs, err := c.FindPRsForCommit(ctx, "owner", "repo", sha)
	if err != nil {
		t.Fatalf("FindPRsForCommit with a failing compare: %v; want the PR dropped, not an error", err)
	}
	if got := prNumbers(prs); len(got) != 0 {
		t.Fatalf("PR numbers = %v, want none: an unchecked head isn't judged", got)
	}

	broken.Store(false)
	prs, err = c.FindPRsForCommit(ctx, "owner", "repo", sha)
	if err != nil {
		t.Fatalf("FindPRsForCommit after the compare recovered: %v", err)
	}
	if got := prNumbers(prs); len(got) != 1 || got[0] != 9 {
		t.Fatalf("PR numbers = %v, want [9]: the result without the check was cached", got)
	}

	// A new resolution of the same revision (the PR lookup cache off) reuses
	// the cached answer.
	c2 := newTestCommenter(fake, forge.Options{Cache: cache, PRsForCommitTTL: -time.Second})
	before := fake.Calls("IsAncestor")
	prs, err = c2.FindPRsForCommit(ctx, "owner", "repo", sha)
	if err != nil {
		t.Fatalf("FindPRsForCommit with the cached answer: %v", err)
	}
	if got := prNumbers(prs); len(got) != 1 || got[0] != 9 {
		t.Fatalf("PR numbers = %v, want [9]", got)
	}
	if n := fake.Calls("IsAncestor") - before; n != 0 {
		t.Errorf("compare calls = %d, want 0: the answer for an immutable commit pair is cached", n)
	}
}

// A rate-limited compare fails the lookup instead of dropping the PR: the
// processor holds off on rate limits, and dropping would only look like a
// PR that isn't deployed.
func TestFindPRsForCommit_HeadCheckRateLimitFailsLookup(t *testing.T) {
	const sha, head = "deployed1", "prhead09"
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Parents: map[string][]string{sha: {"older"}},
		PRs:     []forgetest.SeedPR{headPR(9, "open", head, sha)},
	})
	fake.SetHook(func(_ context.Context, call forgetest.Call) error {
		if call.Method == "IsAncestor" {
			return &forge.RateLimitError{Reset: time.Now().Add(10 * time.Minute), Err: errors.New("API rate limit exceeded")}
		}
		return nil
	})
	c := newTestCommenter(fake, forge.Options{})

	if _, err := c.FindPRsForCommit(context.Background(), "owner", "repo", sha); !forge.IsRateLimit(err) {
		t.Fatalf("FindPRsForCommit with a rate-limited compare: err = %v, want a rate-limit error", err)
	}
}

// Once the stacked PR's own tip is merged too (a later merge commit on the
// deployed branch), it is judged like any merged PR: its head is a commit the
// walk visited, so no compare call is needed. Its grandchild still isn't
// deployed.
func TestFindPRsForCommit_KeepsStackedPRMergedThroughItsOwnTip(t *testing.T) {
	const merge1, merge2, parentTip, childTip, grandchildTip = "merge0001", "merge0002", "parent01", "child001", "grand001"
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Parents: map[string][]string{
			merge2:        {merge1, childTip},
			merge1:        {"dev0000", parentTip},
			childTip:      {parentTip},
			grandchildTip: {childTip},
		},
		// The child tip resolves to PRs #2 and #3, the parent tip to all three.
		PRs: []forgetest.SeedPR{
			headPR(1, "open", parentTip, parentTip),
			headPR(2, "open", childTip, parentTip, childTip),
			headPR(3, "open", grandchildTip, parentTip, childTip, grandchildTip),
		},
	})
	// The walk's merge-base stop: unknown here, so the walk runs to the
	// plain commit.
	c := newTestCommenter(fake, forge.Options{})

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", merge2)
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	got := prNumbers(prs)
	slices.Sort(got)
	if !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("PR numbers = %v, want [1 2]: both merged through their own tips, #3 isn't deployed", got)
	}
	if n := fake.Calls("IsAncestor"); n != 1 {
		t.Errorf("compare calls = %d, want 1 (only the grandchild)", n)
	}
}

// A lookup cancelled during the compare call fails instead of returning the
// list without the PR: a caller waiting on that lookup with time of its own
// retries on an error, but would take a shortened list as the answer.
func TestFindPRsForCommit_HeadCheckCancelledLeaderLetsWaiterRetry(t *testing.T) {
	const sha, head = "deployed1", "prhead09"
	entered := make(chan struct{})
	var compares atomic.Int32
	// head is an ancestor of sha ("ahead"), but not one the parent walk visits.
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Parents: map[string][]string{sha: {"older"}, "older": {head}},
		PRs:     []forgetest.SeedPR{headPR(9, "open", head, sha)},
	})
	fake.SetHook(func(ctx context.Context, call forgetest.Call) error {
		if call.Method == "IsAncestor" && compares.Add(1) == 1 {
			// The leader's compare: parked until the leader is cancelled.
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	gets := &walkGets{Cache: fetchcache.NewLRU(64)}
	c := newTestCommenter(fake, forge.Options{Cache: gets})

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	defer cancelLeader()
	leaderDone := make(chan error, 1)
	go func() {
		_, err := c.FindPRsForCommit(leaderCtx, "owner", "repo", sha)
		leaderDone <- err
	}()
	waitClosed(t, entered, "leader never reached the compare call")

	type result struct {
		prs []forge.PRInfo
		err error
	}
	waiterDone := make(chan result, 1)
	go func() {
		prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", sha)
		waiterDone <- result{prs, err}
	}()
	waitFor(t, func() bool { return gets.n.Load() >= 3 })
	time.Sleep(20 * time.Millisecond)
	cancelLeader()

	if err := recvErr(t, leaderDone, "cancelled leader"); err == nil {
		t.Error("cancelled leader returned no error")
	}
	select {
	case r := <-waiterDone:
		if r.err != nil {
			t.Fatalf("waiter failed with the leader's cancellation: %v", r.err)
		}
		if got := prNumbers(r.prs); !slices.Equal(got, []int{9}) {
			t.Fatalf("waiter got PRs %v, want [9]: it took the cancelled lookup's list without the PR", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiter never returned")
	}
}
