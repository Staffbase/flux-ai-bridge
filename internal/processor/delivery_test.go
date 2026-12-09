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

package processor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	eventv1 "github.com/fluxcd/pkg/apis/event/v1beta1"
	gh "github.com/google/go-github/v62/github"
	corev1 "k8s.io/api/core/v1"

	"github.com/staffbase/flux-ai-bridge/internal/config"
	"github.com/staffbase/flux-ai-bridge/internal/dedupe"
	bridgegithub "github.com/staffbase/flux-ai-bridge/internal/github"
	"github.com/staffbase/flux-ai-bridge/internal/lifecycle"
	"github.com/staffbase/flux-ai-bridge/internal/readiness"
)

func newRedisDedupe(t *testing.T) (*dedupe.Cache, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", time.Second)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	return c, mr
}

// A GitHub rate limit on delivery puts the PR-head's mark on a cooldown that
// follows GitHub's Retry-After: Flux re-fires during it stay deduped (no
// hammering the limit), and the first event after it re-admits the PR — the
// mark is neither released at once nor kept forever.
func TestProcess_RateLimitedPostCoolsDownMark(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	retryAfter := 3 * time.Minute
	mcpMock := &fakeMCPClient{data: []byte(kustomizationOneInventoryEntry)}
	commenterMock := &fakeCommenter{
		prNumber: 42, prState: "open", prHeadSHA: "prhead111",
		postErr: &gh.AbuseRateLimitError{Message: "secondary rate limit", RetryAfter: &retryAfter},
	}
	cfg := &config.Config{GitHubRepo: "owner/repo", LLMProvider: "none", ReadinessPollInterval: time.Millisecond, ReadinessPollTimeout: 10 * time.Millisecond}
	proc := New(cfg, mcpMock, readiness.NewChecker(mcpMock), nil, commenterMock, nil, cache, slog.Default())
	event := eventv1.Event{InvolvedObject: corev1.ObjectReference{Kind: "Kustomization", Name: "apps", Namespace: "default"}}

	if err := proc.Process(context.Background(), event, "srcrev-aaa"); err == nil {
		t.Fatal("expected the rate-limited post to fail the event")
	}
	if got := mr.TTL("p:default:apps:pr42:prhead111"); got != retryAfter {
		t.Fatalf("mark TTL after a rate limit = %s, want the %s Retry-After", got, retryAfter)
	}

	commenterMock.postErr = nil
	if err := proc.Process(context.Background(), event, "srcrev-bbb"); err != nil {
		t.Fatalf("Process during cooldown: %v", err)
	}
	if len(commenterMock.posts) != 1 {
		t.Fatalf("a re-fire during the cooldown must stay deduped; got %d post attempts", len(commenterMock.posts))
	}

	mr.FastForward(retryAfter + time.Second)
	if err := proc.Process(context.Background(), event, "srcrev-ccc"); err != nil {
		t.Fatalf("Process after cooldown: %v", err)
	}
	if len(commenterMock.posts) != 2 {
		t.Fatalf("the first event after the cooldown must re-admit the PR; got %d post attempts", len(commenterMock.posts))
	}
}

// While the Redis dedupe backend is down every PR would be skipped anyway, so
// after the first failed admission the processor stops before any GitHub
// lookup — and resumes as soon as Redis answers again. The event that first
// hits the outage already reports it (outcome dedupe_error), not a no-op
// success.
func TestProcess_DedupeOutageSkipsGitHubLookups(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	mcpMock := &fakeMCPClient{data: []byte(kustomizationOneInventoryEntry)}
	commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "prhead111"}
	cfg := &config.Config{GitHubRepo: "owner/repo", LLMProvider: "none", ReadinessPollInterval: time.Millisecond, ReadinessPollTimeout: 10 * time.Millisecond}
	proc := New(cfg, mcpMock, readiness.NewChecker(mcpMock), nil, commenterMock, nil, cache, slog.Default())
	event := eventv1.Event{InvolvedObject: corev1.ObjectReference{Kind: "Kustomization", Name: "apps", Namespace: "default"}}

	mr.SetError("LOADING simulated outage")
	if err := proc.Process(context.Background(), event, "srcrev-aaa"); err == nil || !strings.HasPrefix(err.Error(), "dedupe unavailable:") {
		t.Fatalf("first event during the outage: err = %v, want a dedupe unavailable error", err)
	}
	if commenterMock.findCalls != 1 || len(commenterMock.posts) != 0 {
		t.Fatalf("first event: findCalls=%d posts=%d, want 1 lookup and no post (PR skipped as dedupe_unhealthy)",
			commenterMock.findCalls, len(commenterMock.posts))
	}

	err := proc.Process(context.Background(), event, "srcrev-bbb")
	if err == nil || !strings.HasPrefix(err.Error(), "dedupe unavailable:") {
		t.Fatalf("second event during the outage: err = %v, want a dedupe unavailable error", err)
	}
	if commenterMock.findCalls != 1 {
		t.Fatalf("no GitHub lookup may run while dedupe is down; findCalls = %d", commenterMock.findCalls)
	}

	mr.SetError("")
	if err := proc.Process(context.Background(), event, "srcrev-ccc"); err != nil {
		t.Fatalf("event after recovery: %v", err)
	}
	if commenterMock.findCalls != 2 || len(commenterMock.posts) != 1 {
		t.Fatalf("after recovery: findCalls=%d posts=%d, want the pipeline to run again", commenterMock.findCalls, len(commenterMock.posts))
	}
}

func TestSettleBudget(t *testing.T) {
	const timeout = 3 * time.Minute
	if got := settleBudget(context.Background(), timeout); got != timeout {
		t.Errorf("no deadline: %s, want the full %s", got, timeout)
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout+2*time.Minute)
	defer cancel()
	if got := settleBudget(ctx, timeout); got != timeout {
		t.Errorf("ample deadline: %s, want the full %s", got, timeout)
	}

	ctx, cancel = context.WithTimeout(context.Background(), postPollReserve+20*time.Second)
	defer cancel()
	if got := settleBudget(ctx, timeout); got > 20*time.Second || got < 19*time.Second {
		t.Errorf("tight deadline: %s, want about 20s so %s stays free", got, postPollReserve)
	}

	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if got := settleBudget(ctx, timeout); got != time.Second {
		t.Errorf("deadline inside the reserve: %s, want the 1s floor", got)
	}
}

// Delivery outlives the pipeline deadline (the analysis is already paid for)
// but not a cancellation (shutdown).
func TestDeliveryContext(t *testing.T) {
	expired, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	<-expired.Done()
	dctx, stop := deliveryContext(expired)
	defer stop()
	time.Sleep(10 * time.Millisecond) // let a (wrong) AfterFunc cancel run
	if err := dctx.Err(); err != nil {
		t.Fatalf("delivery context after the pipeline deadline: %v, want still alive", err)
	}
	if _, ok := dctx.Deadline(); !ok {
		t.Fatal("delivery context must carry its own deadline")
	}

	parent, cancelParent := context.WithCancel(context.Background())
	dctx, stop = deliveryContext(parent)
	defer stop()
	cancelParent()
	select {
	case <-dctx.Done():
		if !errors.Is(dctx.Err(), context.Canceled) {
			t.Fatalf("delivery context err = %v, want Canceled", dctx.Err())
		}
	case <-time.After(time.Second):
		t.Fatal("cancelling the pipeline (shutdown) must cancel delivery")
	}

	// Deadline first, shutdown later: the expired pipeline context can't
	// report the shutdown, so delivery must follow the attached signal.
	shutdown, stopProcess := context.WithCancel(context.Background())
	defer stopProcess()
	expired, cancel = context.WithTimeout(lifecycle.WithShutdown(context.Background(), shutdown), time.Nanosecond)
	defer cancel()
	<-expired.Done()
	dctx, stop = deliveryContext(expired)
	defer stop()
	time.Sleep(10 * time.Millisecond)
	if err := dctx.Err(); err != nil {
		t.Fatalf("delivery context after the pipeline deadline: %v, want still alive", err)
	}
	stopProcess()
	select {
	case <-dctx.Done():
	case <-time.After(time.Second):
		t.Fatal("shutdown after the pipeline deadline must cancel delivery")
	}
}

// A green PR-head stays frozen (DEDUPE_REEVAL_FAILED_ONLY) until its next
// commit: its success record must not lapse after 2×TTL like failure records
// do, or a quiet night re-analyses it as new.
func TestProcess_SuccessOutcomeRecordOutlivesReEvalWindow(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	cache.WithMaxTTL(720 * time.Hour)
	mcpMock := &fakeMCPClient{
		data:      []byte(kustomizationOneInventoryEntry),
		resources: map[string][]byte{"v1|ConfigMap|any|default": []byte(healthyConfigMapYAML)},
	}
	commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "prhead111"}
	cfg := &config.Config{
		GitHubRepo: "owner/repo", LLMProvider: "none", CommentOnSuccess: true,
		ReadinessPollInterval: time.Millisecond, ReadinessPollTimeout: 10 * time.Millisecond,
		DedupePRReEvalTTL: 10 * time.Minute, DedupeReEvalFailedOnly: true,
	}
	proc := New(cfg, mcpMock, readiness.NewChecker(mcpMock), nil, commenterMock, nil, cache, slog.Default())
	event := eventv1.Event{InvolvedObject: corev1.ObjectReference{Kind: "Kustomization", Name: "apps", Namespace: "default"}}
	if err := proc.Process(context.Background(), event, "srcrev-aaa"); err != nil {
		t.Fatalf("Process: %v", err)
	}
	key := "p:default:apps:pr42:prhead111:outcome"
	if v, err := mr.Get(key); err != nil || v != "success" {
		t.Fatalf("outcome record = %q (%v), want success", v, err)
	}
	if want := 10*time.Minute + labelStateTTL; mr.TTL(key) != want {
		t.Fatalf("success record TTL = %s, want floor + label-state TTL (%s) instead of 2×re-eval (20m) or the 720h backstop", mr.TTL(key), want)
	}
	if got := proc.outcomeRecordTTL("failure"); got != 20*time.Minute {
		t.Fatalf("failure record TTL = %s, want 2×re-eval = 20m", got)
	}
}

// Events inside the re-eval floor are deduped before they can refresh the
// success record, so with a floor longer than labelStateTTL the record must
// still outlive the floor: every event after it has to find the head frozen,
// window after window, not re-analyse it as new.
func TestProcess_SuccessOutcomeRecordOutlivesLongReEvalFloor(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	cache.WithMaxTTL(720 * time.Hour)
	mcpMock := &fakeMCPClient{
		data:      []byte(kustomizationOneInventoryEntry),
		resources: map[string][]byte{"v1|ConfigMap|any|default": []byte(healthyConfigMapYAML)},
	}
	commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "prhead111"}
	analyzer := &fakeAnalyzer{result: "## Status\nall good"}
	floor := labelStateTTL + 24*time.Hour
	cfg := &config.Config{
		GitHubRepo: "owner/repo", LLMProvider: "claude", CommentOnSuccess: true, LLMSkipOnHealthy: false,
		ReadinessPollInterval: time.Millisecond, ReadinessPollTimeout: 10 * time.Millisecond,
		DedupePRReEvalTTL: floor, DedupeReEvalFailedOnly: true,
	}
	proc := New(cfg, mcpMock, readiness.NewChecker(mcpMock), analyzer, commenterMock, nil, cache, slog.Default())
	event := eventv1.Event{InvolvedObject: corev1.ObjectReference{Kind: "Kustomization", Name: "apps", Namespace: "default"}}

	if err := proc.Process(context.Background(), event, "srcrev-aaa"); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if analyzer.calls != 1 {
		t.Fatalf("first event must analyse the head; Analyze calls = %d", analyzer.calls)
	}
	// Regular events, half a floor apart: the ones inside the floor are
	// deduped without refreshing anything, the ones past it are frozen skips.
	for i, rev := range []string{"srcrev-bbb", "srcrev-ccc", "srcrev-ddd", "srcrev-eee"} {
		mr.FastForward(floor/2 + time.Second)
		if err := proc.Process(context.Background(), event, rev); err != nil {
			t.Fatalf("Process (event %d): %v", i+2, err)
		}
		if analyzer.calls != 1 {
			t.Fatalf("green head re-analysed at event %d with a %s floor: success record expired first; Analyze calls = %d", i+2, floor, analyzer.calls)
		}
	}
}

// A healthy analysis whose LLM call failed went out as "LLM analysis
// unavailable". It must not freeze the head like a success does
// (DEDUPE_REEVAL_FAILED_ONLY): the next re-eval retries the LLM and replaces
// the degraded comment.
func TestProcess_HealthyLLMFallbackIsReEvaluated(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	mcpMock := &fakeMCPClient{
		data:      []byte(kustomizationOneInventoryEntry),
		resources: map[string][]byte{"v1|ConfigMap|any|default": []byte(healthyConfigMapYAML)},
	}
	commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "prhead111"}
	analyzer := &fakeAnalyzer{err: errors.New("provider down")}
	cfg := &config.Config{
		GitHubRepo: "owner/repo", LLMProvider: "claude", CommentOnSuccess: true, LLMSkipOnHealthy: false,
		ReadinessPollInterval: time.Millisecond, ReadinessPollTimeout: 10 * time.Millisecond,
		DedupePRReEvalTTL: 10 * time.Minute, DedupeReEvalFailedOnly: true,
	}
	proc := New(cfg, mcpMock, readiness.NewChecker(mcpMock), analyzer, commenterMock, nil, cache, slog.Default())
	event := eventv1.Event{InvolvedObject: corev1.ObjectReference{Kind: "Kustomization", Name: "apps", Namespace: "default"}}

	if err := proc.Process(context.Background(), event, "srcrev-aaa"); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if !strings.Contains(commenterMock.prCommentBody, "LLM analysis unavailable") {
		t.Fatalf("expected the degraded comment, got %q", commenterMock.prCommentBody)
	}

	analyzer.err, analyzer.result = nil, "## Status\nall good"
	mr.FastForward(10*time.Minute + time.Second) // admission mark expires: re-eval window
	if err := proc.Process(context.Background(), event, "srcrev-bbb"); err != nil {
		t.Fatalf("Process (re-eval): %v", err)
	}
	if analyzer.calls != 2 {
		t.Fatalf("re-eval must retry the LLM after a degraded healthy run; Analyze calls = %d", analyzer.calls)
	}
	if strings.Contains(commenterMock.prCommentBody, "LLM analysis unavailable") {
		t.Fatalf("degraded comment not replaced after the LLM recovered: %q", commenterMock.prCommentBody)
	}
}

// A roster that can't be read is not an empty roster. Taking "no known scopes"
// as "every scope reported" would label a head flux-success from one scope's
// green outcome while other Kustomizations of the PR haven't reported. The
// success is held and the head labelled flux-warning instead, and an error is
// returned so deliver releases the admission mark: kept, it would skip the
// head on later events, and the held success would never be written.
func TestReconcileLabels_UnreadableRosterHoldsSuccess(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	// A roster key of the wrong type makes HGETALL fail (WRONGTYPE) while the
	// per-head outcome hash stays readable.
	if err := mr.Set("p:label:o/r:pr42:roster", "not-a-hash"); err != nil {
		t.Fatalf("seed roster key: %v", err)
	}
	commenterMock := &fakeCommenter{}
	proc := New(&config.Config{PRLabelEnabled: true}, nil, nil, nil, commenterMock, nil, cache, slog.Default())

	if err := proc.reconcileLabels(context.Background(), "o", "r", "ns/fast", bridgegithub.PRInfo{Number: 42, HeadSHA: "h1"}, bridgegithub.OutcomeSuccess); err == nil {
		t.Fatal("reconcileLabels must return the roster error so a later event retries the label")
	}
	calls := commenterMock.labelCalls
	if len(calls) != 1 || calls[0].Outcome != bridgegithub.OutcomeWarning {
		t.Fatalf("an unreadable roster must hold flux-success and label the head flux-warning; got %+v", calls)
	}
}

// perPRErrCommenter fails label, comment and comment-removal writes per PR
// number.
type perPRErrCommenter struct {
	*fakeCommenter
	labelErrs, postErrs, removeErrs map[int]error
}

func (c *perPRErrCommenter) SetPRLabels(ctx context.Context, owner, repo string, prNumber int, headSHA string, outcome bridgegithub.Outcome) error {
	if err := c.labelErrs[prNumber]; err != nil {
		return err
	}
	return c.fakeCommenter.SetPRLabels(ctx, owner, repo, prNumber, headSHA, outcome)
}

func (c *perPRErrCommenter) PostOrUpdateCommentKeyed(ctx context.Context, owner, repo, ns, name string, prNumber int, body, stabilityKey string) error {
	if err := c.postErrs[prNumber]; err != nil {
		return err
	}
	return c.fakeCommenter.PostOrUpdateCommentKeyed(ctx, owner, repo, ns, name, prNumber, body, stabilityKey)
}

func (c *perPRErrCommenter) RemoveComment(ctx context.Context, owner, repo, ns, name string, prNumber int) error {
	if err := c.removeErrs[prNumber]; err != nil {
		return err
	}
	return c.fakeCommenter.RemoveComment(ctx, owner, repo, ns, name, prNumber)
}

// labelHookCommenter runs onLabel before each label write.
type labelHookCommenter struct {
	*fakeCommenter
	onLabel func()
}

func (c *labelHookCommenter) SetPRLabels(ctx context.Context, owner, repo string, prNumber int, headSHA string, outcome bridgegithub.Outcome) error {
	if c.onLabel != nil {
		c.onLabel()
	}
	return c.fakeCommenter.SetPRLabels(ctx, owner, repo, prNumber, headSHA, outcome)
}

// A de-scope label write that fails must stay retryable even when the backend
// fails right after it: keeping the retry state may not need a roster write
// after the failed label write, since that write can fail as well. Here Redis
// rejects every command from the failed label write until the event ends; once
// it recovers, the next event retries the write and finishes the de-scope.
func TestProcess_DeScope_FailedLabelWriteRetriedWhenBackendFailsToo(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	owner, repo, pr, head := "owner", "repo", 42, "h-new"
	cache.AddPRScope(owner, repo, pr, "default/apps", time.Hour)
	cache.AddPRScope(owner, repo, pr, "default/other", time.Hour)
	cache.PutScopeOutcome(owner, repo, pr, head, "default/apps", string(bridgegithub.OutcomeSuccess), time.Hour)
	cache.PutScopeOutcome(owner, repo, pr, head, "default/other", string(bridgegithub.OutcomeFailure), time.Hour)

	mcpMock := &fakeMCPClient{data: []byte(kustomizationOneInventoryEntry)} // inventory: default_any__ConfigMap
	fc := &fakeCommenter{
		prNumber: pr, prState: "open", prHeadSHA: head,
		prFiles:  []bridgegithub.PRFile{{Path: "x.yaml", BlobSHA: "b1", Status: "modified"}},
		blobs:    map[string][]byte{"b1": []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: nope\n  namespace: default\n")},
		labelErr: errors.New("server error"),
	}
	commenterMock := &labelHookCommenter{fakeCommenter: fc, onLabel: func() { mr.SetError("LOADING Redis is loading the dataset in memory") }}
	cfg := &config.Config{GitHubRepo: owner + "/" + repo, LLMProvider: "none", PRLabelEnabled: true, ReadinessPollInterval: time.Millisecond, ReadinessPollTimeout: 10 * time.Millisecond}
	proc := New(cfg, mcpMock, readiness.NewChecker(mcpMock), nil, commenterMock, nil, cache, slog.Default())
	event := eventv1.Event{InvolvedObject: corev1.ObjectReference{Kind: "Kustomization", Name: "other", Namespace: "default"}}

	_ = proc.Process(context.Background(), event, "srcrev") // the outage may fail the event too
	if len(fc.labelCalls) == 0 {
		t.Fatal("the de-scope did not attempt a label write")
	}

	mr.SetError("")
	commenterMock.onLabel = nil
	fc.labelErr = nil
	before := len(fc.labelCalls)
	if err := proc.Process(context.Background(), event, "srcrev"); err != nil {
		t.Fatalf("Process (retry): %v", err)
	}
	if calls := fc.labelCalls[before:]; len(calls) == 0 || calls[len(calls)-1].Outcome != bridgegithub.OutcomeSuccess {
		t.Fatalf("the failed de-scope label write was not retried; label calls on the next event %+v", calls)
	}
	if slices.Contains(cache.PRScopes(owner, repo, pr), "default/other") {
		t.Fatal("default/other still on the roster after the retried de-scope")
	}
	if mr.HGet("p:label:owner/repo:pr42:roster", "default/other") != "" {
		t.Fatal("the pending de-scope marker outlived the retried label write")
	}
}

// A de-scope whose per-head outcome can't be removed must not go on: the label
// rewrite would still count the stale outcome, and dropping the marker after it
// would leave no retry state. The marker stays, and once the outcome can be
// removed, the next event finishes the de-scope, on the same head or after a
// push (the marker is on the head-independent roster).
func TestProcess_DeScope_FailedOutcomeRemovalKeepsMarker(t *testing.T) {
	for _, retryHead := range []string{"h-new", "h-next"} {
		t.Run("retry on "+retryHead, func(t *testing.T) {
			cache, mr := newRedisDedupe(t)
			owner, repo, pr, head := "owner", "repo", 42, "h-new"
			roster := "p:label:owner/repo:pr42:roster"
			outcomes := "p:label:owner/repo:pr42:" + head
			cache.AddPRScope(owner, repo, pr, "default/apps", time.Hour)
			cache.AddPRScope(owner, repo, pr, "default/other", time.Hour)
			// The visit is recorded: its start would read the broken outcomes.
			_ = cache.SetPRHeadEpoch(owner, repo, pr, head, "", 0)
			// A per-head outcome key of the wrong type makes HDEL fail (WRONGTYPE).
			if err := mr.Set(outcomes, "not-a-hash"); err != nil {
				t.Fatalf("seed outcome key: %v", err)
			}

			mcpMock := &fakeMCPClient{data: []byte(kustomizationOneInventoryEntry)} // inventory: default_any__ConfigMap
			fc := &fakeCommenter{
				prNumber: pr, prState: "open", prHeadSHA: head,
				prFiles: []bridgegithub.PRFile{{Path: "x.yaml", BlobSHA: "b1", Status: "modified"}},
				blobs:   map[string][]byte{"b1": []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: nope\n  namespace: default\n")},
			}
			cfg := &config.Config{GitHubRepo: owner + "/" + repo, LLMProvider: "none", PRLabelEnabled: true, ReadinessPollInterval: time.Millisecond, ReadinessPollTimeout: 10 * time.Millisecond}
			proc := New(cfg, mcpMock, readiness.NewChecker(mcpMock), nil, fc, nil, cache, slog.Default())
			event := eventv1.Event{InvolvedObject: corev1.ObjectReference{Kind: "Kustomization", Name: "other", Namespace: "default"}}

			_ = proc.Process(context.Background(), event, "srcrev")
			if got := mr.HGet(roster, "default/other"); got != "descoping" {
				t.Fatalf("a failed outcome removal must keep the de-scope marker; roster entry = %q", got)
			}

			mr.Del(outcomes)
			fc.prHeadSHA = retryHead
			// Outcomes for a head exist only once the bridge has seen it as the
			// PR's head (a head change clears them): record that first.
			_ = cache.SetPRHeadEpoch(owner, repo, pr, retryHead, "", 0)
			cache.PutScopeOutcome(owner, repo, pr, retryHead, "default/apps", string(bridgegithub.OutcomeSuccess), time.Hour)
			cache.PutScopeOutcome(owner, repo, pr, retryHead, "default/other", string(bridgegithub.OutcomeFailure), time.Hour)
			before := len(fc.labelCalls)
			if err := proc.Process(context.Background(), event, "srcrev"); err != nil {
				t.Fatalf("Process (retry): %v", err)
			}
			calls := fc.labelCalls[before:]
			if len(calls) == 0 || calls[len(calls)-1].Outcome != bridgegithub.OutcomeSuccess || calls[len(calls)-1].HeadSHA != retryHead {
				t.Fatalf("the retried de-scope did not drop the stale failure on %s; label calls %+v", retryHead, calls)
			}
			if mr.HGet(roster, "default/other") != "" {
				t.Fatal("the de-scope marker outlived the finished de-scope")
			}
		})
	}
}

// A rate-limited label write on one PR keeps its cooldown when a later PR's
// comment write (post, or removal when suppressed) then fails for another
// reason: returning only that error's zero cooldown would release the first
// PR's mark, and the next event would hit GitHub again before the limit
// resets.
func TestDeliver_LabelCooldownSurvivesLaterCommentError(t *testing.T) {
	retryAfter := 3 * time.Minute
	for _, suppress := range []bool{false, true} {
		commenterMock := &perPRErrCommenter{
			fakeCommenter: &fakeCommenter{},
			labelErrs: map[int]error{1: &gh.AbuseRateLimitError{
				Response:   &http.Response{StatusCode: http.StatusForbidden, Request: httptest.NewRequest(http.MethodPost, "https://api.example.com/labels", nil)},
				Message:    "secondary rate limit",
				RetryAfter: &retryAfter,
			}},
			postErrs:   map[int]error{2: errors.New("server error")},
			removeErrs: map[int]error{2: errors.New("server error")},
		}
		proc := New(&config.Config{PRLabelEnabled: true}, nil, nil, nil, commenterMock, nil, dedupe.NewNoExpiry(16), slog.Default())
		cooldown, err := proc.deliver(context.Background(), prDelivery{
			owner: "o", repo: "r", ns: "ns", name: "k", body: "b", stabilityKey: "b",
			outcome: bridgegithub.OutcomeSuccess, suppress: suppress,
		}, []bridgegithub.PRInfo{{Number: 1, HeadSHA: "a"}, {Number: 2, HeadSHA: "b"}}, map[int]bool{})
		if err == nil {
			t.Fatalf("suppress=%v: expected PR 2's comment error", suppress)
		}
		if cooldown != retryAfter {
			t.Errorf("suppress=%v: cooldown = %s, want PR 1's %s label Retry-After", suppress, cooldown, retryAfter)
		}
	}
}

// One batch, two deliveries: the self-removal report for PR 42, whose label
// write is rate-limited, then the normal report for PR 43. The second
// delivery's zero cooldown must not overwrite the first one's, or PR 42's mark
// is released instead of cooled down.
func TestProcess_SelfRemovalLabelCooldownSurvivesNormalDelivery(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	retryAfter := 3 * time.Minute
	commenterMock := &perPRErrCommenter{
		fakeCommenter: &fakeCommenter{
			prs: []bridgegithub.PRInfo{
				{Number: 42, HeadSHA: "head42", State: "open"},
				{Number: 43, HeadSHA: "head43", State: "open"},
			},
			filesByPR: map[int][]bridgegithub.PRFile{
				42: {selfRemovalCRDFile, {Path: "clusters/base/legacy-crds-ks.yaml", BlobSHA: "ks-blob", Status: "removed"}},
				43: {selfRemovalCRDFile},
			},
			blobs: map[string][]byte{"crd-blob": []byte(selfRemovalCRD), "ks-blob": []byte(selfRemovalCR)},
		},
		labelErrs: map[int]error{42: &gh.AbuseRateLimitError{
			Response:   &http.Response{StatusCode: http.StatusForbidden, Request: httptest.NewRequest(http.MethodPost, "https://api.example.com/labels", nil)},
			Message:    "secondary rate limit",
			RetryAfter: &retryAfter,
		}},
	}
	mcpMock := &fakeMCPClient{
		data:                 []byte(selfRemovalChild),
		kustomizationsByName: map[string][]byte{"flux-system/cluster-base": []byte(selfRemovalParent)},
		resources:            selfRemovalSources,
	}
	cfg := &config.Config{
		LLMProvider: "none", PRLabelEnabled: true, CommentOnSuccess: true,
		ReadinessPollInterval: time.Millisecond, ReadinessPollTimeout: 10 * time.Millisecond,
	}
	proc := New(cfg, mcpMock, readiness.NewChecker(mcpMock), nil, commenterMock, nil, cache, slog.Default())
	event := eventv1.Event{
		InvolvedObject: corev1.ObjectReference{Kind: "Kustomization", Name: "legacy-crds", Namespace: "flux-system"},
		Severity:       eventv1.EventSeverityError,
		Message:        "kustomization path not found: stat /tmp/x: no such file or directory",
	}
	if err := proc.Process(context.Background(), event, "sha-teardown"); err != nil {
		t.Fatalf("Process() error: %v", err)
	}
	if len(commenterMock.posts) != 2 {
		t.Fatalf("expected both PRs' comments, got %+v", commenterMock.posts)
	}
	if got := mr.TTL("p:flux-system:legacy-crds:pr42:head42"); got != retryAfter {
		t.Fatalf("PR 42 mark TTL after its rate-limited label = %s, want the %s Retry-After", got, retryAfter)
	}
}

// labelStateKeyTTL returns the TTL of PR 42's scope→outcome map for head h1.
func labelStateKeyTTL(t *testing.T, mr *miniredis.Miniredis) time.Duration {
	t.Helper()
	const key = "p:label:owner/repo:pr42:h1"
	if !mr.Exists(key) {
		t.Fatalf("no scope outcomes stored under %s; keys: %v", key, mr.Keys())
	}
	return mr.TTL(key)
}

// A skipped head's label is re-asserted from its scope outcomes, so they must
// outlive the admission mark that keeps it skipped. With re-eval off the mark
// lives until the persistence backstop; outcomes kept only labelStateTTL would
// leave a PR that returns to the head later with nothing to re-assert from,
// and the head is never re-analysed.
func TestProcess_ScopeOutcomesLiveAsLongAsTheAdmissionMark(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	cache.WithMaxTTL(720 * time.Hour)
	mcpMock := &fakeMCPClient{
		data:      []byte(kustomizationOneInventoryEntry),
		resources: map[string][]byte{"v1|ConfigMap|any|default": []byte(healthyConfigMapYAML)},
	}
	commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "h1"}
	cfg := &config.Config{
		GitHubRepo: "owner/repo", LLMProvider: "none", PRLabelEnabled: true,
		ReadinessPollInterval: time.Millisecond, ReadinessPollTimeout: 10 * time.Millisecond,
	}
	proc := New(cfg, mcpMock, readiness.NewChecker(mcpMock), nil, commenterMock, nil, cache, slog.Default())
	event := eventv1.Event{InvolvedObject: corev1.ObjectReference{Kind: "Kustomization", Name: "apps", Namespace: "default"}}
	if err := proc.Process(context.Background(), event, "srcrev"); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if got := labelStateKeyTTL(t, mr); got != 720*time.Hour {
		t.Fatalf("scope outcomes TTL with re-eval off = %s, want the 720h backstop the admission mark has", got)
	}
	if got := mr.TTL("p:label:owner/repo:pr42:roster"); got != 720*time.Hour {
		t.Fatalf("roster TTL with re-eval off = %s, want the 720h backstop like the outcomes", got)
	}
}

// A head whose events keep being skipped (a green head frozen for weeks) must
// keep its scope outcomes: each skip renews them, so a push and a force-push
// back after labelStateTTL still find what to re-assert from.
func TestProcess_SkippedHeadRenewsItsScopeOutcomes(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	cache.WithMaxTTL(720 * time.Hour)
	mcpMock := &fakeMCPClient{
		data:      []byte(kustomizationOneInventoryEntry),
		resources: map[string][]byte{"v1|ConfigMap|any|default": []byte(healthyConfigMapYAML)},
	}
	commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "h1"}
	cfg := &config.Config{
		GitHubRepo: "owner/repo", LLMProvider: "none", PRLabelEnabled: true,
		ReadinessPollInterval: time.Millisecond, ReadinessPollTimeout: 10 * time.Millisecond,
		DedupePRReEvalTTL: 30 * 24 * time.Hour, // keeps the head on the "already analysed" skip
	}
	proc := New(cfg, mcpMock, readiness.NewChecker(mcpMock), nil, commenterMock, nil, cache, slog.Default())
	event := eventv1.Event{InvolvedObject: corev1.ObjectReference{Kind: "Kustomization", Name: "apps", Namespace: "default"}}
	if err := proc.Process(context.Background(), event, "srcrev"); err != nil {
		t.Fatalf("Process: %v", err)
	}
	mr.FastForward(6 * 24 * time.Hour)
	if err := proc.Process(context.Background(), event, "srcrev"); err != nil {
		t.Fatalf("skipped Process: %v", err)
	}
	if got := labelStateKeyTTL(t, mr); got != proc.scopeOutcomeTTL() || got <= cfg.DedupePRReEvalTTL {
		t.Fatalf("scope outcomes TTL after a skip = %s, want renewed to %s, past the admission mark's %s",
			got, proc.scopeOutcomeTTL(), cfg.DedupePRReEvalTTL)
	}
	if got := mr.TTL("p:label:owner/repo:pr42:roster"); got != proc.scopeOutcomeTTL() {
		t.Fatalf("roster TTL after a skip = %s, want renewed to %s with the outcomes", got, proc.scopeOutcomeTTL())
	}
	if success := proc.outcomeRecordTTL(string(bridgegithub.OutcomeSuccess)); proc.scopeOutcomeTTL() < success {
		t.Fatalf("scope outcomes TTL %s, want at least the success outcome record's %s (frozen-healthy skip)", proc.scopeOutcomeTTL(), success)
	}
}

// The roster decides whether a head's outcomes are complete, so skipped events
// must keep it alive with them. The roster holds apps and web; on head h2 only
// apps reports (success), so the label is held at flux-warning. apps' events
// keep being skipped past labelStateTTL after the roster was last written: an
// expired roster would read as empty and the re-assert would write
// flux-success, although web never reported for h2.
func TestProcess_SkippedHeadKeepsTheRosterAlive(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	cache.WithMaxTTL(720 * time.Hour)
	mcpMock := &fakeMCPClient{
		data:      []byte(kustomizationOneInventoryEntry),
		resources: map[string][]byte{"v1|ConfigMap|any|default": []byte(healthyConfigMapYAML)},
	}
	commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "h1"}
	cfg := &config.Config{
		GitHubRepo: "owner/repo", LLMProvider: "none", PRLabelEnabled: true,
		ReadinessPollInterval: time.Millisecond, ReadinessPollTimeout: 10 * time.Millisecond,
		DedupePRReEvalTTL: 30 * 24 * time.Hour, // keeps the head on the "already analysed" skip
	}
	proc := New(cfg, mcpMock, readiness.NewChecker(mcpMock), nil, commenterMock, nil, cache, slog.Default())
	ctx := context.Background()
	event := eventv1.Event{InvolvedObject: corev1.ObjectReference{Kind: "Kustomization", Name: "apps", Namespace: "default"}}

	// h1: apps and web report → roster {apps, web}.
	if err := proc.Process(ctx, event, "srcrev"); err != nil {
		t.Fatalf("Process apps@h1: %v", err)
	}
	if err := proc.reconcileLabels(ctx, "owner", "repo", "default/web", bridgegithub.PRInfo{Number: 42, HeadSHA: "h1"}, bridgegithub.OutcomeSuccess); err != nil {
		t.Fatalf("reconcileLabels web@h1: %v", err)
	}
	// h2: only apps reports → success held, flux-warning.
	commenterMock.prHeadSHA = "h2"
	if err := proc.Process(ctx, event, "srcrev"); err != nil {
		t.Fatalf("Process apps@h2: %v", err)
	}
	last := func() labelCall { return commenterMock.labelCalls[len(commenterMock.labelCalls)-1] }
	if l := last(); l.HeadSHA != "h2" || l.Outcome != bridgegithub.OutcomeWarning {
		t.Fatalf("setup: label = %+v, want flux-warning on h2 (web pending)", l)
	}

	// apps' events keep being skipped, past labelStateTTL since the roster write.
	for range 2 {
		mr.FastForward(5 * 24 * time.Hour)
		if err := proc.Process(ctx, event, "srcrev"); err != nil {
			t.Fatalf("skipped Process: %v", err)
		}
	}
	if l := last(); l.HeadSHA != "h2" || l.Outcome != bridgegithub.OutcomeWarning {
		t.Fatalf("label after the roster's original expiry = %+v, want flux-warning on h2: web never reported", l)
	}
}

// On Redis, a PR's recorded visit outlives the records keyed by it, also
// with a persistence backstop shorter than the success outcome record's 7
// days, and every event for the head renews it. Lost, it would make a return
// to the head look like its first visit, whose records are still held.
func TestResolveHeadEpochs_VisitOutlivesItsRecords(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	cache = cache.WithMaxTTL(time.Hour)
	commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "h1"}
	cfg := &config.Config{GitHubRepo: "owner/repo", LLMProvider: "none", PRLabelEnabled: true, DedupePersistenceMaxTTL: time.Hour}
	proc := New(cfg, &fakeMCPClient{}, nil, nil, commenterMock, nil, cache, slog.Default())
	looked := []bridgegithub.PRInfo{{Number: 42, State: "open", HeadSHA: "h1"}}
	const visitKey = "p:label:owner/repo:pr42:head"
	successRecord := proc.outcomeRecordTTL(string(bridgegithub.OutcomeSuccess))

	if _, err := proc.resolveHeadEpochs(context.Background(), "owner", "repo", looked); err != nil {
		t.Fatalf("resolveHeadEpochs: %v", err)
	}
	if ttl := mr.TTL(visitKey); ttl <= successRecord {
		t.Fatalf("visit TTL = %s, want longer than the success outcome record's %s", ttl, successRecord)
	}

	mr.FastForward(6 * 24 * time.Hour)
	if _, err := proc.resolveHeadEpochs(context.Background(), "owner", "repo", looked); err != nil {
		t.Fatalf("resolveHeadEpochs: %v", err)
	}
	if ttl := mr.TTL(visitKey); ttl <= successRecord {
		t.Errorf("visit TTL after a later event = %s, want it renewed past %s", ttl, successRecord)
	}
}

// A delivery that can't read the PR's visit can't tell whether its analysis
// was superseded by a return to the head, so it changes nothing: no comment
// post or removal, no label, and an error so the mark is released.
func TestDeliver_UnreadableVisitChangesNothing(t *testing.T) {
	for _, suppress := range []bool{false, true} {
		t.Run(fmt.Sprintf("suppress=%v", suppress), func(t *testing.T) {
			cache, mr := newRedisDedupe(t)
			commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "h1"}
			cfg := &config.Config{GitHubRepo: "owner/repo", LLMProvider: "none", PRLabelEnabled: true}
			proc := New(cfg, &fakeMCPClient{}, nil, nil, commenterMock, nil, cache, slog.Default())
			mr.SetError("LOADING simulated outage")

			d := prDelivery{owner: "owner", repo: "repo", ns: "default", name: "apps", body: "b", outcome: bridgegithub.OutcomeSuccess, suppress: suppress}
			keep := map[int]bool{}
			if _, err := proc.deliver(context.Background(), d, []bridgegithub.PRInfo{{Number: 42, State: "open", HeadSHA: "h1"}}, keep); err == nil {
				t.Fatal("deliver with an unreadable visit: err = nil, want an error")
			}
			if len(commenterMock.posts) != 0 || len(commenterMock.removeCalls) != 0 || len(commenterMock.labelCalls) != 0 || keep[42] {
				t.Errorf("deliver changed the PR: posts %d, removes %d, labels %d, mark kept %v",
					len(commenterMock.posts), len(commenterMock.removeCalls), len(commenterMock.labelCalls), keep[42])
			}
			if err := proc.reconcileLabels(context.Background(), "owner", "repo", "default/apps", bridgegithub.PRInfo{Number: 42, State: "open", HeadSHA: "h1"}, bridgegithub.OutcomeSuccess); err == nil || len(commenterMock.labelCalls) != 0 {
				t.Errorf("reconcileLabels with an unreadable visit = %v, %d label calls; want an error and no label", err, len(commenterMock.labelCalls))
			}
		})
	}
}

// breakHeadScopes turns the head's Redis set into a plain string, so every
// write of it fails (WRONGTYPE) while the rest of the backend works.
func breakHeadScopes(t *testing.T, cache *dedupe.Cache, mr *miniredis.Miniredis, head string) {
	t.Helper()
	_ = cache.AddHeadScope("owner", "repo", 42, head, "probe", 0)
	for _, k := range mr.Keys() {
		if strings.HasSuffix(k, ":expect:"+head) {
			mr.Del(k)
			if err := mr.Set(k, "broken"); err != nil {
				t.Fatalf("set %s: %v", k, err)
			}
			return
		}
	}
	t.Fatalf("no head set key among %v", mr.Keys())
}

// A delivery whose Kustomization can't be recorded in its head's set is
// retried (the mark is released): kept, skipped events would only backfill
// it, and a return to the head before then would turn green without it. A
// retirement whose record fails is retried the same way, and leaves the
// Kustomization on the roster until it lands.
func TestDeliver_UnsavedHeadScopeIsRetried(t *testing.T) {
	for _, retire := range []bool{false, true} {
		t.Run(fmt.Sprintf("retire=%v", retire), func(t *testing.T) {
			cache, mr := newRedisDedupe(t)
			commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "h1"}
			cfg := &config.Config{GitHubRepo: "owner/repo", LLMProvider: "none", PRLabelEnabled: true, CommentOnSuccess: true}
			proc := New(cfg, &fakeMCPClient{}, nil, nil, commenterMock, nil, cache, slog.Default())
			_ = cache.SetPRHeadEpoch("owner", "repo", 42, "h1", "", 0)
			cache.AddPRScope("owner", "repo", 42, "default/web", 0)
			breakHeadScopes(t, cache, mr, "h1")

			d := prDelivery{owner: "owner", repo: "repo", ns: "default", name: "web", body: "report", outcome: bridgegithub.OutcomeSuccess}
			if retire {
				d.record, d.retireScope = outcomeRecordSelfRemoval, true
			}
			keepMark := map[int]bool{}
			if _, err := proc.deliver(context.Background(), d, []bridgegithub.PRInfo{{Number: 42, State: "open", HeadSHA: "h1"}}, keepMark); err != nil {
				t.Fatalf("deliver: %v", err)
			}
			if keepMark[42] {
				t.Error("the mark was kept although the head's set wasn't written; nothing would retry it")
			}
			if !slices.Contains(cache.PRScopes("owner", "repo", 42), "default/web") {
				t.Errorf("web left the roster before its head's set was written: %v", cache.PRScopes("owner", "repo", 42))
			}
		})
	}
}

// Heads analysed before the per-head set existed have none. A skipped event
// for such a head fills it from the visit's outcomes, and a return to one
// still without a set fills it from its outcomes under the plain head key,
// before relying on it. Either way a Kustomization that reported its own
// removal there goes in as retired (no entry for it is needed beforehand),
// and the fill is saved, so a later return after an incomplete visit still
// waits for every Kustomization.
func TestHeadScopes_LegacyHeadsAreBackfilled(t *testing.T) {
	setup := func(t *testing.T) (*dedupe.Cache, *fakeCommenter, *Processor) {
		cache, _ := newRedisDedupe(t)
		commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "h1"}
		cfg := &config.Config{GitHubRepo: "owner/repo", LLMProvider: "none", PRLabelEnabled: true}
		proc := New(cfg, &fakeMCPClient{}, nil, nil, commenterMock, nil, cache, slog.Default())
		for _, scope := range []string{"default/api", "default/web", "default/old"} {
			cache.PutScopeOutcome("owner", "repo", 42, "h1", scope, "success", 0) // before the upgrade
		}
		cache.RecordPROutcome("default", "old", 42, "h1", outcomeRecordSelfRemoval, 0)
		return cache, commenterMock, proc
	}
	want := map[string]bool{"default/api": false, "default/web": false, "default/old": true}
	sorted := func(s []string) []string { slices.Sort(s); return s }

	t.Run("skipped event", func(t *testing.T) {
		cache, _, proc := setup(t)
		proc.reassertPRLabel(context.Background(), "owner", "repo", bridgegithub.PRInfo{Number: 42, State: "open", HeadSHA: "h1"})
		if got, err := cache.ReadHeadScopes("owner", "repo", 42, "h1"); err != nil || !maps.Equal(got, want) {
			t.Errorf("head set after a skipped event = %v, %v; want %v", got, err, want)
		}
	})
	t.Run("return without a set", func(t *testing.T) {
		cache, commenterMock, proc := setup(t)
		ctx := context.Background()
		visit := func(head string) bridgegithub.PRInfo {
			t.Helper()
			commenterMock.prHeadSHA = head
			got, err := proc.resolveHeadEpochs(ctx, "owner", "repo", []bridgegithub.PRInfo{{Number: 42, State: "open", HeadSHA: head}})
			if err != nil || len(got) != 1 {
				t.Fatalf("resolveHeadEpochs %s = %+v, %v", head, got, err)
			}
			return got[0]
		}
		_ = cache.SetPRHeadEpoch("owner", "repo", 42, "h2", "e2", 0)
		back := visit("h1")
		if got := sorted(cache.PRScopes("owner", "repo", 42)); !slices.Equal(got, []string{"default/api", "default/web"}) {
			t.Errorf("roster after the return = %v, want api and web", got)
		}
		if got, err := cache.ReadHeadScopes("owner", "repo", 42, "h1"); err != nil || !maps.Equal(got, want) {
			t.Errorf("head set after the return = %v, %v; want %v saved", got, err, want)
		}

		// Only api reports before the PR leaves again; h2 de-scopes web.
		if err := proc.reconcileLabels(ctx, "owner", "repo", "default/api", back, bridgegithub.OutcomeSuccess); err != nil {
			t.Fatalf("reconcileLabels: %v", err)
		}
		h2 := visit("h2")
		proc.descopeLabel(ctx, "owner", "repo", h2, "default/web")
		visit("h1")
		if !slices.Contains(cache.PRScopes("owner", "repo", 42), "default/web") {
			t.Errorf("second return dropped web: roster %v", cache.PRScopes("owner", "repo", 42))
		}
	})
}

// The fill of a head's set fails on an unreadable outcomes map like on an
// unreadable set: a return to a head without a set then records no visit
// and lists nothing, and the next event retries, instead of recording a
// visit whose roster misses the head's Kustomizations.
func TestResolveHeadEpochs_UnreadableLegacyOutcomesKeepTheVisitUnrecorded(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "h1"}
	cfg := &config.Config{GitHubRepo: "owner/repo", LLMProvider: "none", PRLabelEnabled: true}
	proc := New(cfg, &fakeMCPClient{}, nil, nil, commenterMock, nil, cache, slog.Default())
	_ = cache.SetPRHeadEpoch("owner", "repo", 42, "h2", "e2", 0)
	k := "p:label:owner/repo:pr42:h1"
	if err := mr.Set(k, "broken"); err != nil {
		t.Fatalf("set %s: %v", k, err)
	}
	_, err := proc.resolveHeadEpochs(context.Background(), "owner", "repo", []bridgegithub.PRInfo{{Number: 42, State: "open", HeadSHA: "h1"}})
	if !errors.Is(err, errHeadScopesUnreadable) {
		t.Errorf("resolveHeadEpochs = %v, want errHeadScopesUnreadable", err)
	}
	if head, _, _, _ := cache.PRHeadEpoch("owner", "repo", 42); head != "h2" {
		t.Errorf("visit = %s, want h2 still recorded", head)
	}
}

// Skipped events renew a head's set along with its outcomes and the roster,
// also when nothing is missing from it, so a long incomplete visit doesn't
// let the set expire and be rebuilt from the outcomes of that visit alone.
func TestReassertPRLabel_RenewsTheHeadSet(t *testing.T) {
	cache, mr := newRedisDedupe(t)
	commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "h1"}
	cfg := &config.Config{GitHubRepo: "owner/repo", LLMProvider: "none", PRLabelEnabled: true, DedupePRReEvalTTL: time.Hour}
	proc := New(cfg, &fakeMCPClient{}, nil, nil, commenterMock, nil, cache, slog.Default())
	cache.PutScopeOutcome("owner", "repo", 42, "h1", "default/api", "success", time.Minute)
	_ = cache.AddHeadScope("owner", "repo", 42, "h1", "default/api", time.Minute)
	_ = cache.AddHeadScope("owner", "repo", 42, "h1", "default/web", time.Minute)
	proc.reassertPRLabel(context.Background(), "owner", "repo", bridgegithub.PRInfo{Number: 42, State: "open", HeadSHA: "h1"})
	if got, want := mr.TTL("p:label:owner/repo:pr42:expect:h1"), proc.scopeOutcomeTTL(); got != want {
		t.Errorf("head set TTL after a skipped event = %v, want %v", got, want)
	}
}

// A delayed skipped event of a visit the PR left doesn't backfill the head's
// set: the PR returned to the head since, and the current visit de-scoped a
// Kustomization from it, which the old visit's outcomes would add back.
func TestReassertPRLabel_ObsoleteVisitDoesNotBackfill(t *testing.T) {
	cache, _ := newRedisDedupe(t)
	commenterMock := &fakeCommenter{prNumber: 42, prState: "open", prHeadSHA: "h1"}
	cfg := &config.Config{GitHubRepo: "owner/repo", LLMProvider: "none", PRLabelEnabled: true}
	proc := New(cfg, &fakeMCPClient{}, nil, nil, commenterMock, nil, cache, slog.Default())
	for _, scope := range []string{"default/api", "default/web"} {
		cache.PutScopeOutcome("owner", "repo", 42, "h1", scope, "success", 0) // the first visit
	}
	_ = cache.AddHeadScope("owner", "repo", 42, "h1", "default/api", 0) // web was de-scoped since
	_ = cache.SetPRHeadEpoch("owner", "repo", 42, "h1", "e2", 0)        // the return
	proc.reassertPRLabel(context.Background(), "owner", "repo", bridgegithub.PRInfo{Number: 42, State: "open", HeadSHA: "h1"})
	got, err := cache.ReadHeadScopes("owner", "repo", 42, "h1")
	if err != nil || !maps.Equal(got, map[string]bool{"default/api": false}) {
		t.Errorf("head set after an obsolete skipped event = %v, %v; want only api", got, err)
	}
}
