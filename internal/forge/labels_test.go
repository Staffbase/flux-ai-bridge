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
	"strings"
	"sync/atomic"
	"testing"

	"github.com/staffbase/flux-ai-bridge/internal/fetchcache"
	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/forgetest"
)

// isLabelWrite reports whether c is a label call (an add or a remove).
func isLabelWrite(c forgetest.Call) bool {
	return c.Method == "AddLabels" || c.Method == "RemoveLabel"
}

// labelCalls returns the label calls in log, in order.
func labelCalls(log []forgetest.Call) []forgetest.Call {
	var out []forgetest.Call
	for _, c := range log {
		if isLabelWrite(c) {
			out = append(out, c)
		}
	}
	return out
}

// labelOps renders the label calls in log as "add <names>" or
// "remove <name>".
func labelOps(log []forgetest.Call) []string {
	var ops []string
	for _, c := range labelCalls(log) {
		if c.Method == "AddLabels" {
			ops = append(ops, "add "+strings.Join(c.Labels, ","))
		} else {
			ops = append(ops, "remove "+c.Labels[0])
		}
	}
	return ops
}

// labelRequests renders the label calls in log as "POST <label>", one per
// added label, or "DELETE <label>".
func labelRequests(log []forgetest.Call) []string {
	var ops []string
	for _, c := range labelCalls(log) {
		if c.Method == "AddLabels" {
			for _, l := range c.Labels {
				ops = append(ops, "POST "+l)
			}
		} else {
			ops = append(ops, "DELETE "+c.Labels[0])
		}
	}
	return ops
}

// failRemoveOf returns a hook that fails each removal of a name in names with
// a server error.
func failRemoveOf(names ...string) func(context.Context, forgetest.Call) error {
	return func(_ context.Context, c forgetest.Call) error {
		if c.Method == "RemoveLabel" && slices.Contains(names, c.Labels[0]) {
			return errors.New("500 Internal Server Error")
		}
		return nil
	}
}

func TestSetPRLabels(t *testing.T) {
	cases := []struct {
		name    string
		outcome forge.Outcome
		want    []forgetest.Call
	}{
		{
			name:    "success → add flux-success, remove flux-failed + flux-warning",
			outcome: forge.OutcomeSuccess,
			want: []forgetest.Call{
				{Method: "AddLabels", PR: 42, Labels: []string{"flux-success"}},
				{Method: "RemoveLabel", PR: 42, Labels: []string{"flux-failed"}},
				{Method: "RemoveLabel", PR: 42, Labels: []string{"flux-warning"}},
			},
		},
		{
			name:    "failure → add flux-failed, remove flux-success + flux-warning",
			outcome: forge.OutcomeFailure,
			want: []forgetest.Call{
				{Method: "AddLabels", PR: 42, Labels: []string{"flux-failed"}},
				{Method: "RemoveLabel", PR: 42, Labels: []string{"flux-success"}},
				{Method: "RemoveLabel", PR: 42, Labels: []string{"flux-warning"}},
			},
		},
		{
			name:    "warning → add flux-warning, remove flux-success + flux-failed",
			outcome: forge.OutcomeWarning,
			want: []forgetest.Call{
				{Method: "AddLabels", PR: 42, Labels: []string{"flux-warning"}},
				{Method: "RemoveLabel", PR: 42, Labels: []string{"flux-success"}},
				{Method: "RemoveLabel", PR: 42, Labels: []string{"flux-failed"}},
			},
		},
		{
			name:    "none → remove all three, no add",
			outcome: forge.OutcomeNone,
			want: []forgetest.Call{
				{Method: "RemoveLabel", PR: 42, Labels: []string{"flux-success"}},
				{Method: "RemoveLabel", PR: 42, Labels: []string{"flux-failed"}},
				{Method: "RemoveLabel", PR: 42, Labels: []string{"flux-warning"}},
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fake := forgetest.NewFakeDriver(forgetest.Seed{})
			cm := newTestCommenter(fake, forge.Options{})
			if err := cm.SetPRLabels(context.Background(), "owner", "repo", 42, "h1", c.outcome); err != nil {
				t.Fatalf("SetPRLabels: %v", err)
			}
			got := labelCalls(fake.Log())
			if len(got) != len(c.want) {
				t.Fatalf("got %d label calls, want %d: %+v", len(got), len(c.want), got)
			}
			for i, w := range c.want {
				if got[i].Method != w.Method || got[i].PR != w.PR || !slices.Equal(got[i].Labels, w.Labels) {
					t.Errorf("call %d: got %s #%d %v, want %s #%d %v",
						i, got[i].Method, got[i].PR, got[i].Labels, w.Method, w.PR, w.Labels)
				}
			}
		})
	}
}

// Custom label names (Options.PRLabelSuccess/PRLabelFailure) must drive the
// add/remove ops instead of the flux-success/flux-failed defaults.
func TestSetPRLabels_CustomNames(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	cm := newTestCommenter(fake, forge.Options{PRLabelSuccess: "deploy-ok", PRLabelFailure: "deploy-broken", PRLabelWarning: "deploy-pending"})
	if err := cm.SetPRLabels(context.Background(), "owner", "repo", 42, "h1", forge.OutcomeFailure); err != nil {
		t.Fatalf("SetPRLabels: %v", err)
	}
	got := labelRequests(fake.Log()) // "POST <label>" / "DELETE <label>"
	want := map[string]bool{"POST deploy-broken": true, "DELETE deploy-ok": true, "DELETE deploy-pending": true}
	if len(got) != 3 {
		t.Fatalf("custom-name failure ops = %v, want 3 ops", got)
	}
	for _, op := range got {
		if !want[op] {
			t.Errorf("unexpected op %q; want a subset of POST deploy-broken / DELETE deploy-ok / DELETE deploy-pending", op)
		}
	}
}

// Setting the warning label equal to the failed label must make a warning
// outcome ADD that label (so a merge gate keyed on it blocks) WITHOUT the
// add/remove pair cancelling out — i.e. we never DELETE a label we just added.
func TestSetPRLabels_WarningEqualsFailed_NoSelfRemove(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	// warning == failed == "flux-failed"
	cm := newTestCommenter(fake, forge.Options{PRLabelWarning: "flux-failed"})
	if err := cm.SetPRLabels(context.Background(), "owner", "repo", 42, "h1", forge.OutcomeWarning); err != nil {
		t.Fatalf("SetPRLabels: %v", err)
	}
	got := labelRequests(fake.Log()) // "POST <label>" / "DELETE <label>"
	// Expect: POST flux-failed, DELETE flux-success. The failed label must NOT
	// be in the remove set even though the warning→remove list names it.
	for _, op := range got {
		if op == "DELETE flux-failed" {
			t.Fatalf("warning removed the label it was adding (flux-failed); ops = %v", got)
		}
	}
	hasPost, hasDelSuccess := false, false
	for _, op := range got {
		switch op {
		case "POST flux-failed":
			hasPost = true
		case "DELETE flux-success":
			hasDelSuccess = true
		}
	}
	if !hasPost || !hasDelSuccess || len(got) != 2 {
		t.Errorf("warning==failed ops = %v, want exactly POST flux-failed + DELETE flux-success", got)
	}
}

// TestSetPRLabels_TransitionOnly pins the API-call-saving contract:
// when the outcome hasn't changed since the last successful write, the
// bridge MUST NOT call the labels API again. Asserts both:
//   - Two consecutive same-outcome calls → exactly one set of API ops
//   - A subsequent different-outcome call → API hit again, then cached
func TestSetPRLabels_TransitionOnly(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	counts := func() (post, del int) { return fake.Calls("AddLabels"), fake.Calls("RemoveLabel") }

	// Wire a real LRU cache (the default is Disabled). The labels calls are
	// what we're verifying get skipped on repeats — the cache is the
	// mechanism.
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})
	ctx := context.Background()

	// First call: success outcome → 1 add (success) + 2 removes (failed +
	// warning). Cache is empty, so this is a clean miss → API.
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("call 1: %v", err)
	}
	if postCalls, delCalls := counts(); postCalls != 1 || delCalls != 2 {
		t.Fatalf("after call 1: post=%d del=%d, want post=1 del=2", postCalls, delCalls)
	}

	// Second call with the SAME outcome — must be a no-op. This is the
	// load-bearing assertion: if the bridge re-issues the API ops on
	// every reconcile, the user pays for it on every Flux event.
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("call 2: %v", err)
	}
	if postCalls, delCalls := counts(); postCalls != 1 || delCalls != 2 {
		t.Errorf("after call 2 (same outcome): post=%d del=%d, want unchanged (1, 2)", postCalls, delCalls)
	}

	// Third call with a DIFFERENT outcome — cache mismatches, so the
	// transition triggers the full reconciliation again (1 add + 2 removes).
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeFailure); err != nil {
		t.Fatalf("call 3: %v", err)
	}
	if postCalls, delCalls := counts(); postCalls != 2 || delCalls != 4 {
		t.Errorf("after call 3 (outcome flipped): post=%d del=%d, want post=2 del=4", postCalls, delCalls)
	}

	// Fourth call: failure again — cached, no API.
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeFailure); err != nil {
		t.Fatalf("call 4: %v", err)
	}
	if postCalls, delCalls := counts(); postCalls != 2 || delCalls != 4 {
		t.Errorf("after call 4 (same outcome as 3): post=%d del=%d, want unchanged (2, 4)", postCalls, delCalls)
	}
}

// TestSetPRLabels_DoesNotCacheOnPartialFailure pins the rollback rule:
// if a label op errors mid-way, the cache must NOT be written. The next
// call (even with the same outcome) must hit the API again to retry,
// not return a false-positive "already done" from a stale cache entry.
func TestSetPRLabels_DoesNotCacheOnPartialFailure(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	var adds atomic.Int32
	fake.SetHook(func(_ context.Context, c forgetest.Call) error {
		// First two adds fail with a server error; once we let one
		// through, the cache writes and the next call is a cache hit.
		if c.Method == "AddLabels" && adds.Add(1) <= 2 {
			return errors.New("500 Internal Server Error")
		}
		return nil
	})

	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})
	ctx := context.Background()

	// First two calls error. The cache must remain empty across them.
	for i := 1; i <= 2; i++ {
		if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err == nil {
			t.Fatalf("call %d: expected error from 500, got nil", i)
		}
	}
	// Third call succeeds (the add goes through) — cache populates.
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("call 3: %v", err)
	}
	if postCalls := fake.Calls("AddLabels"); postCalls != 3 {
		t.Fatalf("expected 3 add attempts (cache must NOT short-circuit on prior failures); got %d", postCalls)
	}
	// Fourth call is the steady-state cache hit.
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("call 4: %v", err)
	}
	if postCalls := fake.Calls("AddLabels"); postCalls != 3 {
		t.Errorf("call 4 after successful write must be a cache hit; got %d add calls", postCalls)
	}
}

// A transition that adds the new label but fails to remove the old one must
// not leave the PREVIOUS outcome's record in the cache: a later call with that
// outcome would hit it and leave both labels on the PR.
func TestSetPRLabels_PartialTransitionInvalidatesPriorOutcome(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	var failDel atomic.Bool
	fake.SetHook(func(_ context.Context, c forgetest.Call) error {
		if c.Method == "RemoveLabel" && failDel.Load() {
			return errors.New("500 Internal Server Error")
		}
		return nil
	})
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})
	ctx := context.Background()

	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("seed success: %v", err)
	}
	failDel.Store(true)
	// flux-failed is added, removing flux-success fails.
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeFailure); err == nil {
		t.Fatal("failure transition with a failing remove must return an error")
	}
	failDel.Store(false)
	mark := len(fake.Log())

	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("back to success: %v", err)
	}
	got := strings.Join(labelOps(fake.Log()[mark:]), "; ")
	if !strings.Contains(got, "add "+forge.DefaultPRLabelSuccess) || !strings.Contains(got, "remove "+forge.DefaultPRLabelFailure) {
		t.Fatalf("success after a partial failure transition must reconcile (add %s, remove %s); got [%s]",
			forge.DefaultPRLabelSuccess, forge.DefaultPRLabelFailure, got)
	}
}

// Renaming an outcome label must re-apply the labels at the same head: the
// record written under the old names must not short-circuit the new one.
func TestSetPRLabels_RenamedLabelReappliesAtSameHead(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	shared := fetchcache.NewLRU(64) // stands for Redis across a restart
	ctx := context.Background()

	before := newTestCommenter(fake, forge.Options{Cache: shared})
	if err := before.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("before rename: %v", err)
	}
	after := newTestCommenter(fake, forge.Options{Cache: shared, PRLabelSuccess: "deploy-ok"})
	if err := after.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("after rename: %v", err)
	}
	var added []string
	for _, c := range fake.Log() {
		if c.Method == "AddLabels" {
			added = append(added, c.Labels...)
		}
	}
	if len(added) != 2 || added[1] != "deploy-ok" {
		t.Fatalf("added labels = %v, want the renamed label deploy-ok applied at the same head", added)
	}
}

// After a label rename, the next reconcile removes the old name the bridge
// applied: the outcome record names the labels it was written under.
func TestSetPRLabels_RenameRemovesRetiredLabel(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	shared := fetchcache.NewLRU(64) // stands for Redis across a restart
	ctx := context.Background()

	before := newTestCommenter(fake, forge.Options{Cache: shared})
	if err := before.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("before rename: %v", err)
	}
	mark := len(fake.Log())

	after := newTestCommenter(fake, forge.Options{Cache: shared, PRLabelSuccess: "deploy-ok"})
	if err := after.SetPRLabels(ctx, "owner", "repo", 42, "h2", forge.OutcomeFailure); err != nil {
		t.Fatalf("after rename: %v", err)
	}
	got := strings.Join(labelOps(fake.Log()[mark:]), "; ")
	if !strings.Contains(got, "remove "+forge.DefaultPRLabelSuccess) {
		t.Fatalf("a failure after renaming the success label must remove the old %s; got [%s]",
			forge.DefaultPRLabelSuccess, got)
	}
	if !strings.Contains(got, "add "+forge.DefaultPRLabelFailure) || !strings.Contains(got, "remove deploy-ok") {
		t.Fatalf("the failure reconcile itself must still run; got [%s]", got)
	}
}

// Only the label the recorded outcome applied is retired. The other old names
// were removed by that reconcile, so if one is on the PR now, someone else put
// it there (it may be in use for something else after the rename).
func TestSetPRLabels_RenameKeepsLabelsTheBridgeDidNotApply(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	shared := fetchcache.NewLRU(64)
	ctx := context.Background()

	before := newTestCommenter(fake, forge.Options{Cache: shared})
	if err := before.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("before rename: %v", err)
	}
	mark := len(fake.Log())

	after := newTestCommenter(fake, forge.Options{Cache: shared, PRLabelFailure: "deploy-broken"})
	if err := after.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("after rename: %v", err)
	}
	got := strings.Join(labelOps(fake.Log()[mark:]), "; ")
	if strings.Contains(got, "remove "+forge.DefaultPRLabelFailure) {
		t.Fatalf("the old failure name was never applied by the recorded outcome and must stay; got [%s]", got)
	}
	if strings.Contains(got, "remove "+forge.DefaultPRLabelSuccess) {
		t.Fatalf("the success name is still configured and must not be removed; got [%s]", got)
	}
}

// A failed removal of the retired label keeps the old record, so the next
// reconcile still knows the old name and retries.
func TestSetPRLabels_RetiredLabelRemovalRetries(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	shared := fetchcache.NewLRU(64)
	ctx := context.Background()

	before := newTestCommenter(fake, forge.Options{Cache: shared})
	if err := before.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("before rename: %v", err)
	}

	fake.SetHook(failRemoveOf(forge.DefaultPRLabelSuccess))
	failing := newTestCommenter(fake, forge.Options{Cache: shared, PRLabelSuccess: "deploy-ok"})
	if err := failing.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err == nil {
		t.Fatal("a failing removal of the retired label must return an error")
	}
	fake.SetHook(nil)
	mark := len(fake.Log())

	retry := newTestCommenter(fake, forge.Options{Cache: shared, PRLabelSuccess: "deploy-ok"})
	if err := retry.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("retry: %v", err)
	}
	got := strings.Join(labelOps(fake.Log()[mark:]), "; ")
	if !strings.Contains(got, "remove "+forge.DefaultPRLabelSuccess) || !strings.Contains(got, "add deploy-ok") {
		t.Fatalf("the retry must remove the retired %s and add deploy-ok; got [%s]", forge.DefaultPRLabelSuccess, got)
	}
}

// TestSetPRLabels_RemoveLabelNotFoundIsSwallowed pins the idempotency
// contract: a 404 on RemoveLabelForIssue means "label wasn't on the PR" —
// the next state-transition replay must not trip on it.
func TestSetPRLabels_RemoveLabelNotFoundIsSwallowed(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	fake.SetHook(func(_ context.Context, c forgetest.Call) error {
		if c.Method == "RemoveLabel" {
			return forge.NotFound(errors.New("404 Label does not exist"))
		}
		return nil
	})
	c := newTestCommenter(fake, forge.Options{})
	if err := c.SetPRLabels(context.Background(), "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("SetPRLabels must swallow 404 on remove; got %v", err)
	}
}

// Regression for a PR where a reviewer manually removed flux-success and
// a NEW commit didn't restore it: the transition cache was PR-scoped, so the
// new head's identical aggregate hit the cache and skipped the write. The
// cache entry is head-scoped now: same head + same outcome stays a no-op
// (a manual removal is a deliberate override for that head), but a new head
// always re-asserts the labels.
func TestSetPRLabels_NewHeadReassertsAfterManualRemoval(t *testing.T) {
	// Removes of labels the PR doesn't carry answer 404 — fine.
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(64)})
	ctx := context.Background()

	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "head-1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("first: %v", err)
	}
	// A reviewer removes flux-success by hand.
	fake.SetLabels(42)
	// Same head, same outcome: cached no-op — a reviewer's manual removal
	// stands for this head.
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "head-1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("second: %v", err)
	}
	if n := fake.Calls("AddLabels"); n != 1 {
		t.Fatalf("same head must stay cached; add calls = %d, want 1", n)
	}
	// New commit: the cache misses and the labels are re-asserted even though
	// the aggregate outcome is unchanged.
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "head-2", forge.OutcomeSuccess); err != nil {
		t.Fatalf("new head: %v", err)
	}
	if n := fake.Calls("AddLabels"); n != 2 {
		t.Fatalf("new head must re-assert labels; add calls = %d, want 2", n)
	}
}

// If the outcome record can't be dropped before the labels change, the
// labels must not change: a remove that then fails leaves both labels on the
// PR, and a later reconcile of the old outcome trusts the record and skips,
// so both stay.
func TestSetPRLabels_UnconfirmedRecordDropSkipsTheReconcile(t *testing.T) {
	ctx := context.Background()
	// The fake holds the PR's label set; failRemove makes every remove fail
	// with a 502.
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	var failRemove atomic.Bool
	fake.SetHook(func(_ context.Context, c forgetest.Call) error {
		if c.Method == "RemoveLabel" && failRemove.Load() {
			return errors.New("502 Bad Gateway")
		}
		return nil
	})
	cache := &flakyCache{Cache: fetchcache.NewLRU(64)}
	c := newTestCommenter(fake, forge.Options{Cache: cache})
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("success: %v", err)
	}

	cache.failDelete.Store(true)
	failRemove.Store(true)
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeFailure); err == nil {
		t.Error("failure reconcile with an unconfirmed record drop returned nil")
	}

	cache.failDelete.Store(false)
	failRemove.Store(false)
	if err := c.SetPRLabels(ctx, "owner", "repo", 42, "h1", forge.OutcomeSuccess); err != nil {
		t.Fatalf("success again: %v", err)
	}
	got := fake.Labels(42)
	slices.Sort(got)
	if len(got) != 1 || got[0] != "flux-success" {
		t.Fatalf("labels = %v, want [flux-success]", got)
	}
}
