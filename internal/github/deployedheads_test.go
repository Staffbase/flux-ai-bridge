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
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/staffbase/flux-ai-bridge/internal/fetchcache"
	bridgegithub "github.com/staffbase/flux-ai-bridge/internal/github"
)

func prNumbers(prs []bridgegithub.PRInfo) []int {
	var out []int
	for _, pr := range prs {
		out = append(out, pr.Number)
	}
	return out
}

// serveCompare answers GET /compare/base...head with the given status and
// counts the calls.
func serveCompare(mux *http.ServeMux, base, head, status string, calls *atomic.Int32) {
	mux.HandleFunc("/api/v3/repos/owner/repo/compare/"+base+"..."+head, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": status})
	})
}

// A dev-branch merge commit brings in the tip of a PR's branch. GitHub also
// returns, for that tip, the PRs stacked on the branch (their heads contain
// it), but their own changes are not merged, so they must not be judged at
// this revision. The PR merged through its own head is confirmed without a
// compare call.
func TestFindPRsForCommit_DropsStackedPRs(t *testing.T) {
	const mergeSHA, parentTip, childTip, grandchildTip = "merge0001", "parent01", "child001", "grand001"
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v3/repos/owner/repo/commits/"+mergeSHA+"/pulls", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]map[string]any{})
	})
	mux.HandleFunc("/api/v3/repos/owner/repo/commits/"+mergeSHA, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"sha": mergeSHA, "parents": []map[string]any{{"sha": "dev0000"}, {"sha": parentTip}}})
	})
	mux.HandleFunc("/api/v3/repos/owner/repo/commits/"+parentTip+"/pulls", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{"number": 1, "state": "open", "head": map[string]any{"sha": parentTip}},
			{"number": 2, "state": "open", "head": map[string]any{"sha": childTip}},
			{"number": 3, "state": "open", "head": map[string]any{"sha": grandchildTip}},
		})
	})
	serveNonMergeCommit(mux, "dev0000")
	var compares atomic.Int32
	serveCompare(mux, childTip, mergeSHA, "behind", &compares)
	serveCompare(mux, grandchildTip, mergeSHA, "diverged", &compares)
	c := newCommenter(t, mux)

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", mergeSHA)
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if got := prNumbers(prs); len(got) != 1 || got[0] != 1 {
		t.Fatalf("PR numbers = %v, want [1]: the stacked PRs #2 and #3 aren't deployed", got)
	}
	if n := compares.Load(); n != 2 {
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
	}{
		{status: "ahead", keep: true},     // head is an ancestor of the revision
		{status: "identical", keep: true}, // same commit under another spelling
		{status: "behind", keep: false},   // a push the revision doesn't have yet
		{status: "diverged", keep: false}, // a force-push away from the revision
	} {
		t.Run(tc.status, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("/api/v3/repos/owner/repo/commits/"+sha+"/pulls", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{"number": 9, "state": "open", "head": map[string]any{"sha": head}},
					{"number": 10, "state": "closed", "merged_at": "2026-01-01T00:00:00Z", "head": map[string]any{"sha": "merged10"}},
					{"number": 11, "state": "closed", "head": map[string]any{"sha": "closed11"}},
				})
			})
			serveNonMergeCommit(mux, sha)
			var compares atomic.Int32
			serveCompare(mux, head, sha, tc.status, &compares)
			c := newCommenter(t, mux)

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
			if n := compares.Load(); n != 1 {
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
	var compares atomic.Int32
	newMux := func() *http.ServeMux {
		mux := http.NewServeMux()
		mux.HandleFunc("/api/v3/repos/owner/repo/commits/"+sha+"/pulls", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]map[string]any{{"number": 9, "state": "open", "head": map[string]any{"sha": head}}})
		})
		serveNonMergeCommit(mux, sha)
		mux.HandleFunc("/api/v3/repos/owner/repo/compare/"+head+"..."+sha, func(w http.ResponseWriter, _ *http.Request) {
			compares.Add(1)
			if broken.Load() {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ahead"})
		})
		return mux
	}
	cache := fetchcache.NewLRU(64)
	c := newCommenterWithOptions(t, newMux(), bridgegithub.Options{Cache: cache})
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
	c2 := newCommenterWithOptions(t, newMux(), bridgegithub.Options{Cache: cache, PRsForCommitTTL: -time.Second})
	before := compares.Load()
	prs, err = c2.FindPRsForCommit(ctx, "owner", "repo", sha)
	if err != nil {
		t.Fatalf("FindPRsForCommit with the cached answer: %v", err)
	}
	if got := prNumbers(prs); len(got) != 1 || got[0] != 9 {
		t.Fatalf("PR numbers = %v, want [9]", got)
	}
	if n := compares.Load() - before; n != 0 {
		t.Errorf("compare calls = %d, want 0: the answer for an immutable commit pair is cached", n)
	}
}

// A rate-limited compare fails the lookup instead of dropping the PR: the
// processor holds off on rate limits, and dropping would only look like a
// PR that isn't deployed.
func TestFindPRsForCommit_HeadCheckRateLimitFailsLookup(t *testing.T) {
	const sha, head = "deployed1", "prhead09"
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v3/repos/owner/repo/commits/"+sha+"/pulls", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]map[string]any{{"number": 9, "state": "open", "head": map[string]any{"sha": head}}})
	})
	serveNonMergeCommit(mux, sha)
	mux.HandleFunc("/api/v3/repos/owner/repo/compare/"+head+"..."+sha, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-RateLimit-Limit", "5000")
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(time.Now().Add(10*time.Minute).Unix(), 10))
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(map[string]any{"message": "API rate limit exceeded"})
	})
	c := newCommenter(t, mux)

	if _, err := c.FindPRsForCommit(context.Background(), "owner", "repo", sha); !bridgegithub.IsRateLimit(err) {
		t.Fatalf("FindPRsForCommit with a rate-limited compare: err = %v, want a rate-limit error", err)
	}
}

// Once the stacked PR's own tip is merged too (a later merge commit on the
// deployed branch), it is judged like any merged PR: its head is a commit the
// walk visited, so no compare call is needed. Its grandchild still isn't
// deployed.
func TestFindPRsForCommit_KeepsStackedPRMergedThroughItsOwnTip(t *testing.T) {
	const merge1, merge2, parentTip, childTip, grandchildTip = "merge0001", "merge0002", "parent01", "child001", "grand001"
	stack := []map[string]any{
		{"number": 1, "state": "open", "head": map[string]any{"sha": parentTip}},
		{"number": 2, "state": "open", "head": map[string]any{"sha": childTip}},
		{"number": 3, "state": "open", "head": map[string]any{"sha": grandchildTip}},
	}
	mux := http.NewServeMux()
	serveJSON := func(path string, body any) {
		mux.HandleFunc("/api/v3/repos/owner/repo/"+path, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(body)
		})
	}
	serveJSON("commits/"+merge2+"/pulls", []map[string]any{})
	serveJSON("commits/"+merge2, map[string]any{"sha": merge2, "parents": []map[string]any{{"sha": merge1}, {"sha": childTip}}})
	serveJSON("commits/"+merge1, map[string]any{"sha": merge1, "parents": []map[string]any{{"sha": "dev0000"}, {"sha": parentTip}}})
	serveJSON("commits/"+childTip+"/pulls", stack[1:])
	serveJSON("commits/"+parentTip+"/pulls", stack)
	serveNonMergeCommit(mux, "dev0000")
	var compares atomic.Int32
	serveCompare(mux, grandchildTip, merge2, "behind", &compares)
	// The walk's merge-base stop: unknown here, so the walk runs to the
	// plain commit.
	c := newCommenter(t, mux)

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", merge2)
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	got := prNumbers(prs)
	slices.Sort(got)
	if !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("PR numbers = %v, want [1 2]: both merged through their own tips, #3 isn't deployed", got)
	}
	if n := compares.Load(); n != 1 {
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
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v3/repos/owner/repo/commits/"+sha+"/pulls", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]map[string]any{{"number": 9, "state": "open", "head": map[string]any{"sha": head}}})
	})
	serveNonMergeCommit(mux, sha)
	mux.HandleFunc("/api/v3/repos/owner/repo/compare/"+head+"..."+sha, func(w http.ResponseWriter, r *http.Request) {
		if compares.Add(1) == 1 {
			// The leader's compare: parked until the leader is cancelled.
			close(entered)
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ahead"})
	})
	gets := &walkGets{Cache: fetchcache.NewLRU(64)}
	c := newCommenterWithOptions(t, mux, bridgegithub.Options{Cache: gets})

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	defer cancelLeader()
	leaderDone := make(chan error, 1)
	go func() {
		_, err := c.FindPRsForCommit(leaderCtx, "owner", "repo", sha)
		leaderDone <- err
	}()
	waitClosed(t, entered, "leader never reached the compare call")

	type result struct {
		prs []bridgegithub.PRInfo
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
