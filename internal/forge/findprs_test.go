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

// openPR is an open PR without a head whose branch contains commits: the
// commit-to-PR lookup returns it for each of them.
func openPR(number int, commits ...string) forgetest.SeedPR {
	return forgetest.SeedPR{PRInfo: forge.PRInfo{Number: number, State: "open"}, Commits: commits}
}

// mergedPR is a merged PR without a head whose branch contains commits.
func mergedPR(number int, commits ...string) forgetest.SeedPR {
	return forgetest.SeedPR{PRInfo: forge.PRInfo{Number: number, State: "closed", Merged: true}, Commits: commits}
}

// shaCalls counts the calls to method that named sha.
func shaCalls(fake *forgetest.FakeDriver, method, sha string) int {
	n := 0
	for _, c := range fake.Log() {
		if c.Method == method && c.SHA == sha {
			n++
		}
	}
	return n
}

// probedSHAs returns the commits whose PRs were looked up.
func probedSHAs(fake *forgetest.FakeDriver) map[string]bool {
	probed := map[string]bool{}
	for _, c := range fake.Log() {
		if c.Method == "ListPRsForCommit" {
			probed[c.SHA] = true
		}
	}
	return probed
}

func TestFindPRsForCommit_EmptySHA(t *testing.T) {
	c := newTestCommenter(forgetest.NewFakeDriver(forgetest.Seed{}), forge.Options{})
	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", "")
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if len(prs) != 0 {
		t.Fatalf("expected no PRs for empty SHA, got %+v", prs)
	}
}

func TestFindPRsForCommit_ReturnsPRNumber(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{PRs: []forgetest.SeedPR{openPR(42, "abc123")}})
	c := newTestCommenter(fake, forge.Options{})

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", "abc123")
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if len(prs) != 1 || prs[0].Number != 42 {
		t.Fatalf("expected [PR#42], got %+v", prs)
	}
}

// A deployed branch that is also the head of an open PR (a promotion PR from
// the dev branch) must not hide the PRs merged into it: the direct lookup
// returns the promotion PR, and the parent walk still finds the feature PR.
func TestFindPRsForCommit_DirectHitStillWalksMergeParents(t *testing.T) {
	const mergeSHA, featureHead = "merge0001", "feature1"
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Parents: map[string][]string{mergeSHA: {"dev0000", featureHead}},
		PRs: []forgetest.SeedPR{
			openPR(1, mergeSHA, featureHead), // promotion PR
			openPR(7, featureHead),
		},
	})
	c := newTestCommenter(fake, forge.Options{})

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", mergeSHA)
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	var got []int
	for _, pr := range prs {
		got = append(got, pr.Number)
	}
	if len(got) != 2 || got[0] != 1 || got[1] != 7 {
		t.Fatalf("PR numbers = %v, want [1 7] (promotion PR, then the merged-in feature PR, each once)", got)
	}
}

// The parent walk only adds PRs to the direct lookup's. A walk that fails
// (a 5xx, a rate limit on one ancestor) must not throw away the PRs the
// direct lookup already found for this very commit, and the incomplete
// result must not be cached, so the next event walks again.
func TestFindPRsForCommit_WalkFailureKeepsDirectMatches(t *testing.T) {
	const mergeSHA, featureHead = "merge0001", "feature1"
	var walkBroken atomic.Bool
	walkBroken.Store(true)
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Parents: map[string][]string{mergeSHA: {"dev0000", featureHead}},
		PRs:     []forgetest.SeedPR{openPR(1, mergeSHA), openPR(7, featureHead)},
	})
	fake.SetHook(func(_ context.Context, call forgetest.Call) error {
		if call.Method == "CommitParents" && call.SHA == mergeSHA && walkBroken.Load() {
			return errors.New("502 Bad Gateway")
		}
		return nil
	})
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})
	ctx := context.Background()

	numbers := func(prs []forge.PRInfo) []int {
		var out []int
		for _, pr := range prs {
			out = append(out, pr.Number)
		}
		return out
	}
	prs, err := c.FindPRsForCommit(ctx, "owner", "repo", mergeSHA)
	if err != nil {
		t.Fatalf("FindPRsForCommit with a failing walk: %v; want the direct match", err)
	}
	if got := numbers(prs); len(got) != 1 || got[0] != 1 {
		t.Fatalf("PR numbers = %v, want [1] (the direct match)", got)
	}

	walkBroken.Store(false)
	prs, err = c.FindPRsForCommit(ctx, "owner", "repo", mergeSHA)
	if err != nil {
		t.Fatalf("FindPRsForCommit after the walk recovered: %v", err)
	}
	if got := numbers(prs); len(got) != 2 || got[0] != 1 || got[1] != 7 {
		t.Fatalf("PR numbers = %v, want [1 7]: the incomplete result was cached", got)
	}
}

// TestFindPRsForCommit_CachesWholeResult pins the whole-resolution cache: a
// second FindPRsForCommit for the same source SHA must make ZERO GitHub calls
// — the direct lookup AND the entire merge-parent walk are skipped via the
// `prs-walk:` entry. This is what collapses N Kustomizations reconciling the
// same dev revision (and Flux re-fires) into a single resolution.
func TestFindPRsForCommit_CachesWholeResult(t *testing.T) {
	const mergeSHA = "merge0001"
	const prHead = "feature1"
	// mergeSHA is a 2-parent merge; base is a commit without a merge.
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Parents: map[string][]string{mergeSHA: {"base", prHead}},
		PRs:     []forgetest.SeedPR{openPR(7, prHead)},
	})
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})
	ctx := context.Background()

	prs1, err := c.FindPRsForCommit(ctx, "owner", "repo", mergeSHA)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	if len(prs1) != 1 || prs1[0].Number != 7 {
		t.Fatalf("first: got %+v, want [PR#7]", prs1)
	}
	firstCalls := len(fake.Log())
	if firstCalls == 0 {
		t.Fatal("first resolution should make API calls")
	}

	prs2, err := c.FindPRsForCommit(ctx, "owner", "repo", mergeSHA)
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if len(prs2) != 1 || prs2[0].Number != 7 {
		t.Fatalf("second: got %+v, want [PR#7]", prs2)
	}
	if apiCalls := len(fake.Log()); apiCalls != firstCalls {
		t.Errorf("second FindPRsForCommit for the same SHA must make 0 GitHub calls (prs-walk cache); made %d more", apiCalls-firstCalls)
	}
}

// TestFindPRsForCommit_CoalescesConcurrent pins the single-flight behavior:
// when many events for the SAME source revision arrive concurrently with a
// cold cache (the thundering herd of one event per Kustomization on a new
// push), only ONE of them runs the direct-lookup + merge-parent walk; the
// rest block on it and reuse the result. Without coalescing each would walk,
// producing one full set of GitHub calls per caller. We park the leader
// mid-walk on a barrier and release it only once every waiter has checked
// the result cache and missed, so no waiter can be served from a cache the
// leader filled; then assert exactly one walk's worth of API calls and that
// every caller got the same PR.
func TestFindPRsForCommit_CoalescesConcurrent(t *testing.T) {
	const mergeSHA = "merge0001"
	const prHead = "feature1"
	const callers = 12

	var directMergeCalls atomic.Int32    // lookups of the merge commit's PRs (one per walk)
	leaderEntered := make(chan struct{}) // closed when the first walk reaches the driver
	release := make(chan struct{})       // unblocks the parked leader
	var once sync.Once

	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Parents: map[string][]string{mergeSHA: {"base", prHead}},
		PRs:     []forgetest.SeedPR{openPR(7, prHead)},
	})
	fake.SetHook(func(_ context.Context, call forgetest.Call) error {
		// The merge commit's direct lookup is the first call of the walk:
		// park the leader here so waiters queue behind it.
		if call.Method == "ListPRsForCommit" && call.SHA == mergeSHA {
			directMergeCalls.Add(1)
			once.Do(func() { close(leaderEntered) })
			<-release
		}
		return nil
	})

	gets := &walkGets{Cache: fetchcache.NewLRU(64)}
	c := newTestCommenter(fake, forge.Options{Cache: gets})
	ctx := context.Background()
	// A failed assertion must not leave the leader parked in the hook.
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	type result struct {
		prs []forge.PRInfo
		err error
	}
	results := make(chan result, callers)

	// Leader first; wait until it's parked inside the walk.
	go func() {
		prs, err := c.FindPRsForCommit(ctx, "owner", "repo", mergeSHA)
		results <- result{prs, err}
	}()
	waitClosed(t, leaderEntered, "leader never entered the walk")

	// Now the rest, while the leader is still parked — they must coalesce.
	for i := 0; i < callers-1; i++ {
		go func() {
			prs, err := c.FindPRsForCommit(ctx, "owner", "repo", mergeSHA)
			results <- result{prs, err}
		}()
	}
	// The leader read the result cache twice (before and inside the single
	// flight), each waiter once: all of them missed while the leader is parked.
	waitFor(t, func() bool { return gets.n.Load() >= callers+1 })
	// Give the waiters a beat to join the single flight before releasing.
	time.Sleep(50 * time.Millisecond)
	releaseOnce.Do(func() { close(release) })

	for i := 0; i < callers; i++ {
		var r result
		select {
		case r = <-results:
		case <-time.After(5 * time.Second):
			t.Fatalf("caller %d never returned", i)
		}
		if r.err != nil {
			t.Fatalf("caller %d: %v", i, r.err)
		}
		if len(r.prs) != 1 || r.prs[0].Number != 7 {
			t.Fatalf("caller %d: got %+v, want [PR#7]", i, r.prs)
		}
	}
	if got := directMergeCalls.Load(); got != 1 {
		t.Errorf("expected exactly 1 merge-commit walk across %d concurrent callers (single-flight); got %d", callers, got)
	}
}

// walkGets counts reads of the whole-resolution (prs-walk) cache, so a test
// can wait until its callers have checked that cache before it lets a parked
// leader finish.
type walkGets struct {
	fetchcache.Cache
	n atomic.Int32
}

func (c *walkGets) Get(ctx context.Context, key string) ([]byte, bool) {
	if strings.HasPrefix(key, "prs-walk:") {
		c.n.Add(1)
	}
	return c.Cache.Get(ctx, key)
}

// parkedWalkFake serves a merge commit whose second parent is the head of open
// PR #7. The first direct lookup of the merge commit parks until park returns,
// and then fails with the call's context error if that context has ended.
func parkedWalkFake(entered chan<- struct{}, park func(ctx context.Context)) *forgetest.FakeDriver {
	const mergeSHA, prHead = "merge0001", "feature1"
	var once sync.Once
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Parents: map[string][]string{mergeSHA: {"base", prHead}},
		PRs:     []forgetest.SeedPR{openPR(7, prHead)},
	})
	fake.SetHook(func(ctx context.Context, call forgetest.Call) error {
		if call.Method != "ListPRsForCommit" || call.SHA == prHead {
			return nil
		}
		first := false
		once.Do(func() { first = true })
		if first {
			close(entered)
			park(ctx)
		}
		return ctx.Err()
	})
	return fake
}

// A caller waiting on another event's resolution stops waiting when its own
// context ends, instead of blocking until the leader's walk finishes.
func TestFindPRsForCommit_WaiterCancelStopsWaiting(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	gets := &walkGets{Cache: fetchcache.NewLRU(64)}
	c := newTestCommenter(parkedWalkFake(entered, func(context.Context) { <-release }), forge.Options{Cache: gets})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	leaderDone := make(chan error, 1)
	go func() {
		_, err := c.FindPRsForCommit(context.Background(), "owner", "repo", "merge0001")
		leaderDone <- err
	}()
	waitClosed(t, entered, "leader never entered the walk")

	ctx, cancel := context.WithCancel(context.Background())
	waiterDone := make(chan error, 1)
	go func() {
		_, err := c.FindPRsForCommit(ctx, "owner", "repo", "merge0001")
		waiterDone <- err
	}()
	waitFor(t, func() bool { return gets.n.Load() >= 3 })
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-waiterDone:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("waiter error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled waiter still blocked on the leader's walk")
	}
	releaseOnce.Do(func() { close(release) })
	if err := recvErr(t, leaderDone, "leader"); err != nil {
		t.Errorf("leader: %v", err)
	}
}

// When the leader's context ends mid-walk, a waiter with time left resolves
// the PRs itself instead of failing with the leader's cancellation.
func TestFindPRsForCommit_WaiterSurvivesLeaderCancel(t *testing.T) {
	entered := make(chan struct{})
	gets := &walkGets{Cache: fetchcache.NewLRU(64)}
	c := newTestCommenter(parkedWalkFake(entered, func(ctx context.Context) { <-ctx.Done() }), forge.Options{Cache: gets})

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	defer cancelLeader()
	leaderDone := make(chan error, 1)
	go func() {
		_, err := c.FindPRsForCommit(leaderCtx, "owner", "repo", "merge0001")
		leaderDone <- err
	}()
	waitClosed(t, entered, "leader never entered the walk")

	type result struct {
		prs []forge.PRInfo
		err error
	}
	waiterDone := make(chan result, 1)
	go func() {
		prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", "merge0001")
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
		if len(r.prs) != 1 || r.prs[0].Number != 7 {
			t.Fatalf("waiter got %+v, want [PR#7]", r.prs)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiter never returned")
	}
}

// walkPutTTLs records the TTL of every whole-resolution (prs-walk) write.
type walkPutTTLs struct {
	fetchcache.Cache
	mu   sync.Mutex
	ttls []time.Duration
}

func (c *walkPutTTLs) Put(ctx context.Context, key string, value []byte, ttl time.Duration) {
	if strings.HasPrefix(key, "prs-walk:") {
		c.mu.Lock()
		c.ttls = append(c.ttls, ttl)
		c.mu.Unlock()
	}
	c.Cache.Put(ctx, key, value, ttl)
}

// A resolution built from cached per-commit lookups is as old as the oldest
// of them, so its cache entry must expire with that lookup instead of getting
// a fresh full TTL (which would serve PR state up to twice the TTL old).
func TestFindPRsForCommit_WalkEntryExpiresWithItsOldestLookup(t *testing.T) {
	const ttl, wait = 400 * time.Millisecond, 200 * time.Millisecond
	fake := parkedWalkFake(make(chan struct{}), func(context.Context) {})
	cache := &walkPutTTLs{Cache: fetchcache.NewLRU(64)}
	c := newTestCommenter(fake, forge.Options{Cache: cache, PRsForCommitTTL: ttl})
	ctx := context.Background()

	if _, err := c.FindPRsForCommit(ctx, "owner", "repo", "merge0001"); err != nil {
		t.Fatalf("first: %v", err)
	}
	time.Sleep(wait)
	// A new resolution that reuses the per-commit entries cached above.
	if err := cache.Delete(ctx, "prs-walk:owner/repo/merge0001"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	prs, err := c.FindPRsForCommit(ctx, "owner", "repo", "merge0001")
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if len(prs) != 1 || prs[0].Number != 7 {
		t.Fatalf("second: got %+v, want [PR#7]", prs)
	}

	cache.mu.Lock()
	defer cache.mu.Unlock()
	if len(cache.ttls) == 2 && cache.ttls[1] > ttl-wait {
		t.Fatalf("whole-resolution entry cached for %s; its lookups were already %s old, so at most %s is left", cache.ttls[1], wait, ttl-wait)
	}
}

// TestListPRsForCommit_NegativeCaches pins the rate-limit fix: an EMPTY
// `/commits/{sha}/pulls` result (the common case for a dev-branch merge
// commit, which is the direct lookup at the top of FindPRsForCommit) must be
// cached so repeated events for the same SHA — e.g. many Kustomizations
// reconciling the same dev revision — don't re-query GitHub every time and
// exhaust the rate limit. Without negative caching this was one API call per
// event per Kustomization for the identical SHA.
func TestListPRsForCommit_NegativeCaches(t *testing.T) {
	const sha = "devmerge01"
	// Direct lookup is empty; the commit is a non-merge (single parent) so
	// the walk stops immediately without other lookups.
	fake := forgetest.NewFakeDriver(forgetest.Seed{Parents: map[string][]string{sha: {"base"}}})

	cache := fetchcache.NewLRU(16)
	c := newTestCommenter(fake, forge.Options{Cache: cache})
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		// Evict the whole-resolution entry so each call reaches the direct
		// lookup and only its own (negative) cache can save the API call.
		if err := cache.Delete(ctx, "prs-walk:owner/repo/"+sha); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		prs, err := c.FindPRsForCommit(ctx, "owner", "repo", sha)
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if len(prs) != 0 {
			t.Fatalf("call %d: expected no PRs, got %+v", i, prs)
		}
	}
	if directCalls := shaCalls(fake, "ListPRsForCommit", sha); directCalls != 1 {
		t.Errorf("expected the empty /pulls lookup to be cached after the first call; got %d API calls across 5 reads", directCalls)
	}
}

// Autodev-style: dev merge commit isn't on any PR head branch, but parents[1]
// IS. The bridge should walk one level and find the PR there.
func TestFindPRsForCommit_WalksMergeParent(t *testing.T) {
	const mergeSHA = "merge0001"
	const prHeadSHA = "feature1"
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Parents: map[string][]string{
			// 2 parents, parents[1] is the PR head SHA.
			mergeSHA: {"dev0000", prHeadSHA},
			// dev0000 has 1 parent — stops the walk.
			"dev0000": {"older"},
		},
		// Direct lookup of the merge commit: empty. Parent[1]: the open PR.
		PRs: []forgetest.SeedPR{openPR(99, prHeadSHA)},
	})
	c := newTestCommenter(fake, forge.Options{})

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", mergeSHA)
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if len(prs) != 1 || prs[0].Number != 99 {
		t.Fatalf("expected [PR#99], got %+v", prs)
	}
}

// Autodev batches multiple PRs in one run: chain of merge commits where each
// parents[0] is the previous merge and parents[1] is a PR head. Walking the
// chain reveals all three PRs in one call.
func TestFindPRsForCommit_WalksMergeChain(t *testing.T) {
	const m3 = "merge3"
	const m2 = "merge2"
	const m1 = "merge1"
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Parents: map[string][]string{
			m3:     {m2, "pr3head"},
			m2:     {m1, "pr2head"},
			m1:     {"dev0", "pr1head"},
			"dev0": {"older"},
		},
		PRs: []forgetest.SeedPR{openPR(3, "pr3head"), openPR(2, "pr2head"), openPR(1, "pr1head")},
	})
	c := newTestCommenter(fake, forge.Options{})

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", m3)
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	got := map[int]bool{}
	for _, pr := range prs {
		got[pr.Number] = true
	}
	for _, want := range []int{1, 2, 3} {
		if !got[want] {
			t.Errorf("expected PR #%d in result, got %+v", want, prs)
		}
	}
}

// mergeChainFake serves an autodev-style history: dev tip m2 and m1 merge open
// PRs 2 and 1 onto the default branch's tip, which is itself a merge commit
// (the default branch merges with merge commits), followed by one more
// default-branch merge and a plain commit. The default branch "main" points
// at mainTip, so the merge base of main and m2 follows from the history.
func mergeChainFake(mainTip string) *forgetest.FakeDriver {
	return forgetest.NewFakeDriver(forgetest.Seed{
		DefaultBranch: "main",
		Branches:      map[string]string{"main": mainTip},
		Parents: map[string][]string{
			"m2":      {"m1", "pr2head"},
			"m1":      {"maintip", "pr1head"},
			"maintip": {"mainold", "merged1head"},
			"mainold": {"plain", "merged0head"},
			"plain":   {"root"},
		},
		PRs: []forgetest.SeedPR{
			openPR(2, "pr2head"),
			openPR(1, "pr1head"),
			mergedPR(11, "merged1head"),
			mergedPR(10, "merged0head"),
		},
	})
}

// The walk stops at the merge base with the default branch instead of
// continuing through the default branch's own merge commits, whose tips only
// resolve to already-merged PRs.
func TestFindPRsForCommit_WalkStopsAtDefaultBranchMergeBase(t *testing.T) {
	fake := mergeChainFake("maintip") // merge base of main and m2: maintip
	c := newTestCommenter(fake, forge.Options{})

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", "m2")
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if len(prs) != 2 || prs[0].Number != 2 || prs[1].Number != 1 {
		t.Fatalf("expected [PR#2 PR#1], got %+v", prs)
	}
	if probed := probedSHAs(fake); probed["merged1head"] || probed["merged0head"] {
		t.Errorf("walk probed default-branch history below the merge base: %v", probed)
	}
}

// Without a merge base (unrelated histories, missing permission, API error)
// the walk keeps today's behaviour and runs to the first plain commit.
func TestFindPRsForCommit_WalkWithoutMergeBaseRunsToPlainCommit(t *testing.T) {
	fake := mergeChainFake("maintip")
	fake.SetHook(func(_ context.Context, call forgetest.Call) error {
		if call.Method == "MergeBase" {
			return forge.NotFound(errors.New("No common ancestor"))
		}
		return nil
	})
	c := newTestCommenter(fake, forge.Options{})

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", "m2")
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if len(prs) != 4 {
		t.Fatalf("expected all 4 PRs down to the plain commit, got %+v", prs)
	}
	if !probedSHAs(fake)["merged0head"] {
		t.Error("walk stopped early although no merge base was known")
	}
}

// A deployed commit that is already on the default branch (merge base ==
// the commit) has only merged history below it: the walk probes the commit's
// own merged-in tip and stops at the next merge.
func TestFindPRsForCommit_WalkStopsWhenCommitIsOnDefaultBranch(t *testing.T) {
	fake := mergeChainFake("m2") // main is at m2: the merge base is m2 itself
	c := newTestCommenter(fake, forge.Options{})

	if _, err := c.FindPRsForCommit(context.Background(), "owner", "repo", "m2"); err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if probed := probedSHAs(fake); !probed["pr2head"] || probed["pr1head"] {
		t.Errorf("expected only the deployed merge's own tip to be probed, got %v", probed)
	}
}

// A single merge on top of a plain commit (a default branch that squash- or
// rebase-merges) ends at the plain commit: no merge-base lookup is made.
func TestFindPRsForCommit_ShortWalkSkipsMergeBaseLookup(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		DefaultBranch: "main",
		Parents: map[string][]string{
			"m1":      {"maintip", "pr1head"},
			"maintip": {"older"},
		},
		PRs: []forgetest.SeedPR{openPR(1, "pr1head")},
	})
	c := newTestCommenter(fake, forge.Options{})

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", "m1")
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if len(prs) != 1 || prs[0].Number != 1 {
		t.Fatalf("expected [PR#1], got %+v", prs)
	}
	if lookups := fake.Calls("DefaultBranch"); lookups != 0 {
		t.Errorf("merge-base lookup made for a walk that ends at the first plain commit; repo lookups = %d", lookups)
	}
}

// Plain (non-merge) commit with the direct lookup empty stops the walk
// immediately — no parents to follow.
func TestFindPRsForCommit_NoMergeNoWalk(t *testing.T) {
	const sha = "plain1"
	fake := forgetest.NewFakeDriver(forgetest.Seed{Parents: map[string][]string{sha: {"p1"}}})
	c := newTestCommenter(fake, forge.Options{})

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", sha)
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if len(prs) != 0 {
		t.Fatalf("expected no PRs for non-merge commit, got %+v", prs)
	}
}

func TestFindPRsForCommit_NoPRs(t *testing.T) {
	// FindPRsForCommit walks parents when the direct lookup is empty; a
	// single-parent (non-merge) commit makes the walk terminate immediately.
	fake := forgetest.NewFakeDriver(forgetest.Seed{Parents: map[string][]string{"abc123": {"older"}}})
	c := newTestCommenter(fake, forge.Options{})

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", "abc123")
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if len(prs) != 0 {
		t.Fatalf("expected no PRs, got %+v", prs)
	}
}

// featureChainFake serves a merge chain whose every parents[1] is a feature
// branch tip that directly resolves to a PR, numbered after the tip's last
// letter ('a' → 97 …). parents maps each commit to its parents.
func featureChainFake(parents map[string][]string) *forgetest.FakeDriver {
	var prs []forgetest.SeedPR
	for _, ps := range parents {
		for _, p := range ps {
			if strings.HasPrefix(p, "feature-") {
				prs = append(prs, forgetest.SeedPR{
					PRInfo:  forge.PRInfo{Number: int(p[len(p)-1]), State: "open", Labels: []string{}},
					Commits: []string{p},
				})
			}
		}
	}
	return forgetest.NewFakeDriver(forgetest.Seed{Parents: parents, PRs: prs})
}

// TestFindPRsForCommit_CachesMergeWalk pins the autodev win. Walking
// the parent chain twice — same starting SHA — must hit GetCommit
// exactly ONCE per ancestor: every later walk hits the cache for the
// SAME merge ancestors. Without this, autodev with a deep parent chain
// burns one GetCommit call per hop per event (50 events × 50 hops =
// 2500 calls; with the cache, ~50 calls total).
//
// Fake structure: a 3-deep merge chain (head → m1 → m2 → m3 → base).
// Each merge has 2 parents; parents[1] is a feature-branch tip that
// directly resolves to a PR.
func TestFindPRsForCommit_CachesMergeWalk(t *testing.T) {
	fake := featureChainFake(map[string][]string{
		"head": {"m1", "feature-a"},
		"m1":   {"m2", "feature-b"},
		"m2":   {"m3", "feature-c"},
		"m3":   {"base", "feature-d"},
		"base": {"older"}, // single parent ⇒ stop
	})

	cache := fetchcache.NewLRU(64)
	c := newTestCommenter(fake, forge.Options{
		Cache:           cache,
		ParentWalkDepth: 10,
	})

	ctx := context.Background()

	// First walk: every commit + every parent[1] PR lookup is a miss.
	prs1, err := c.FindPRsForCommit(ctx, "owner", "repo", "head")
	if err != nil {
		t.Fatalf("first walk: %v", err)
	}
	if len(prs1) != 4 {
		t.Fatalf("first walk: got %d PRs, want 4 (feature-a..d)", len(prs1))
	}
	firstCommitCalls := fake.Calls("CommitParents")
	if firstCommitCalls < 4 {
		t.Fatalf("first walk: expected at least 4 GetCommit calls (head + m1..m3), got %d", firstCommitCalls)
	}

	// Second walk from the SAME head: GetCommit calls must NOT increase
	// (every ancestor is now cached). PR-for-commit calls also reuse the
	// cache (PRsForCommitTTL > 0 by default when Options.Cache is set).
	// The whole-resolution entry is evicted first, so the walk really runs
	// and only the per-commit caches can save the calls.
	if err := cache.Delete(ctx, "prs-walk:owner/repo/head"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	prs2, err := c.FindPRsForCommit(ctx, "owner", "repo", "head")
	if err != nil {
		t.Fatalf("second walk: %v", err)
	}
	if len(prs2) != len(prs1) {
		t.Errorf("second walk PR count = %d, want %d", len(prs2), len(prs1))
	}
	if got := fake.Calls("CommitParents"); got != firstCommitCalls {
		t.Errorf("GetCommit calls increased on second walk: %d → %d (cache miss — autodev would burn one round-trip per hop per event without this)",
			firstCommitCalls, got)
	}
}

// TestFindPRsForCommit_NoCacheRewalks is the negative counterpart to
// TestFindPRsForCommit_CachesMergeWalk: with no cache wired (the
// commenter falls back to fetchcache.Disabled()) the second walk MUST
// re-fetch every commit. Pins that the previous test's pass isn't a
// tautology — disabling the cache actually changes behavior.
func TestFindPRsForCommit_NoCacheRewalks(t *testing.T) {
	fake := featureChainFake(map[string][]string{
		"head": {"m1", "feature-a"},
		"m1":   {"base", "feature-b"},
		"base": {"older"},
	})

	// NO Cache option → falls back to Disabled.
	c := newTestCommenter(fake, forge.Options{
		ParentWalkDepth: 10,
	})

	ctx := context.Background()
	if _, err := c.FindPRsForCommit(ctx, "owner", "repo", "head"); err != nil {
		t.Fatalf("first walk: %v", err)
	}
	first := fake.Calls("CommitParents")
	if _, err := c.FindPRsForCommit(ctx, "owner", "repo", "head"); err != nil {
		t.Fatalf("second walk: %v", err)
	}
	if got := fake.Calls("CommitParents"); got != 2*first {
		t.Errorf("without cache the second walk must re-fetch every commit (expected %d, got %d). "+
			"If this fails, the cache is somehow on by default — investigate the Options.Cache fallback in NewCommenter.",
			2*first, got)
	}
}
