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

package dedupe_test

import (
	"maps"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/staffbase/flux-ai-bridge/internal/dedupe"
)

// Wire-protocol-compatible in-memory Redis. Lets us exercise the real
// go-redis client path (SETNX/EXISTS/DEL) without standing up a real
// server in the test environment.
func newRedis(t *testing.T) (*dedupe.Cache, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	return c, mr
}

// Same property as the in-memory MarkPRIfNew test: first call wins, second
// returns false. Verifies that SETNX is hooked up correctly.
func TestRedis_MarkIfNewAtomic(t *testing.T) {
	t.Parallel()
	c, _ := newRedis(t)
	if !markNew(t, c, "ns", "k", "sha") {
		t.Fatal("first call must be new")
	}
	if markNew(t, c, "ns", "k", "sha") {
		t.Fatal("second call must dedupe")
	}
	if !c.HasPR("ns", "k", 1, "sha") {
		t.Fatal("entry must be present after MarkPRIfNew")
	}
}

// Forget evicts the entry; subsequent MarkPRIfNew returns new again.
// Critical for the pipeline-error retry path.
func TestRedis_ForgetEvicts(t *testing.T) {
	t.Parallel()
	c, _ := newRedis(t)
	markNew(t, c, "ns", "k", "sha")
	c.ForgetPR("ns", "k", 1, "sha")
	if c.HasPR("ns", "k", 1, "sha") {
		t.Fatal("entry must be gone after ForgetPR")
	}
	if !markNew(t, c, "ns", "k", "sha") {
		t.Fatal("MarkPRIfNew after ForgetPR must report new again")
	}
}

// State must survive what a process restart looks like — close and rebuild
// the client against the same backing store. This is the property that
// "comments aren't rewritten after a bridge restart" depends on.
func TestRedis_StatePersistsAcrossClientReconnect(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	addr := "redis://" + mr.Addr()

	// First "bridge instance" marks the SHA.
	first, err := dedupe.NewRedis(addr, "", "", "", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis #1: %v", err)
	}
	if !markNew(t, first, "ns", "k", "sha") {
		t.Fatal("first bridge: MarkPRIfNew must report new")
	}

	// Second "bridge instance" (post-restart) reconnects and sees the SHA.
	second, err := dedupe.NewRedis(addr, "", "", "", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis #2: %v", err)
	}
	if !second.HasPR("ns", "k", 1, "sha") {
		t.Fatal("post-restart bridge: HasPR must still see the SHA")
	}
	if markNew(t, second, "ns", "k", "sha") {
		t.Fatal("post-restart bridge: MarkPRIfNew must dedupe, not run pipeline")
	}
}

// SETNX is atomic across concurrent callers: with N goroutines racing to
// mark the same key, exactly one must "win". Same property the in-memory
// path proves with a mutex; here go-redis + miniredis provide it via the
// Redis protocol.
func TestRedis_ConcurrentMarkIfNew(t *testing.T) {
	t.Parallel()
	c, _ := newRedis(t)
	const goroutines = 32
	results := make(chan bool, goroutines)
	for range goroutines {
		// Not markNew: its t.Fatalf would end the worker before it sends,
		// leaving the loop below waiting forever on a backend error.
		go func() {
			isNew, err := c.MarkPRIfNew("ns", "k", 1, "sha", 0)
			if err != nil {
				t.Errorf("MarkPRIfNew: %v", err)
			}
			results <- isNew
		}()
	}
	wins := 0
	for range goroutines {
		if <-results {
			wins++
		}
	}
	if wins != 1 {
		t.Fatalf("expected exactly 1 winner across %d goroutines, got %d", goroutines, wins)
	}
}

// Fail-closed: when the Redis server is unreachable mid-operation,
// MarkPRIfNew now returns (false, err) so the webhook handler can detect
// the unhealthy dedupe and skip the event entirely — fail-open was the
// previous semantics but produced a much worse mode in practice (every
// Flux re-fire would re-run the LLM and repost the same comment because
// the in-process state doesn't survive across replicas, so dedupe had
// no effect during a Redis outage). Skipping > repeating.
func TestRedis_UnreachableServerFailsClosed(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "", 50*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	// Baseline: MarkPRIfNew works while the server is up.
	if !markNew(t, c, "ns", "k", "sha") {
		t.Fatal("baseline MarkPRIfNew must succeed")
	}

	// Kill the server mid-test to simulate a Valkey outage.
	mr.Close()

	// MarkPRIfNew against the dead server must return an error AND a
	// non-true bool — the caller (webhook handler) treats err != nil as
	// "dedupe unhealthy, fail closed".
	isNew, err := c.MarkPRIfNew("ns", "k", 1, "different-sha", 0)
	if err == nil {
		t.Fatal("MarkPRIfNew against dead server must surface the error (fail-closed contract)")
	}
	if isNew {
		t.Fatal("MarkPRIfNew against dead server must return false (no admission) when err != nil")
	}
	// HasPR continues to return false on a dead server — peek path stays
	// fail-open because it's only used for tests/observability and a
	// stale "false" reading is harmless.
	if c.HasPR("ns", "k", 1, "sha") {
		t.Fatal("HasPR against dead server must return false")
	}
}

// Sanity: the constructor reports a hard parse error rather than swallowing
// it (a typo'd DEDUPE_PERSISTENCE_URL must be visible at startup, not just
// at first event).
func TestRedis_BadURLErrors(t *testing.T) {
	t.Parallel()
	if _, err := dedupe.NewRedis("not a url", "", "", "", 0); err == nil {
		t.Fatal("expected parse error for invalid URL")
	}
}

// Password from constructor args is sent on AUTH and lets the client
// pass a server that's configured with RequireAuth. miniredis doesn't
// implement Redis 6 ACL users, so username goes untested here; sentinel
// + production exercise that path.
func TestRedis_PasswordAccepted(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	mr.RequireAuth("s3cret")
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "s3cret", "", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis with creds: %v", err)
	}
	if !markNew(t, c, "ns", "k", "sha") {
		t.Fatal("MarkPRIfNew with matching password must succeed")
	}
}

// Wrong password → fail-closed contract: MarkPRIfNew surfaces the auth
// error rather than silently degrading. The webhook handler treats this
// as "dedupe unhealthy" and skips the event instead of running the LLM
// + posting comments without cross-replica coordination.
func TestRedis_WrongPasswordFailsClosed(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	mr.RequireAuth("expected")
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "wrong", "", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis constructor returned err: %v", err) // construction itself succeeds; Ping warn-logs
	}
	isNew, err := c.MarkPRIfNew("ns", "k", 1, "sha", 0)
	if err == nil {
		t.Fatal("MarkPRIfNew with wrong password must surface the auth error (fail-closed)")
	}
	if isNew {
		t.Fatal("MarkPRIfNew must return false alongside the error so the webhook handler doesn't double-admit")
	}
}

// NewRedisSentinel rejects empty MasterName / empty Addrs at construction so
// misconfigurations surface at bridge boot rather than at the first event.
// miniredis can't simulate a Sentinel quorum, so the happy-path Sentinel
// connection is exercised by the e2e suite; here we only pin the input-
// validation contract that operators rely on for fail-fast deploys.
func TestRedisSentinel_RejectsEmptyConfig(t *testing.T) {
	t.Parallel()
	if _, err := dedupe.NewRedisSentinel(dedupe.SentinelOptions{Addrs: []string{"s1:26379"}}); err == nil {
		t.Fatal("NewRedisSentinel must reject empty MasterName")
	}
	if _, err := dedupe.NewRedisSentinel(dedupe.SentinelOptions{MasterName: "mymaster"}); err == nil {
		t.Fatal("NewRedisSentinel must reject empty Addrs")
	}
}

// prKey mirrors redisStore.keyOf for the per-PR identity, using an explicit
// keyPrefix passed to NewRedis so the tests can seed/inspect raw entries the
// way a pre-DEDUPE_PR_REEVAL_TTL bridge wrote them. Changing the key layout
// in keyOf intentionally breaks these tests.
func prKey(prefix, ns, name string, pr int, sha string) string {
	return prefix + ns + ":" + name + ":pr" + strconv.Itoa(pr) + ":" + sha
}

// A mark written while the re-eval floor was UNSET has no Redis expiry, and
// SETNX never updates an existing key's TTL — so before this migration path
// existed, enabling DEDUPE_PR_REEVAL_TTL left every already-analysed PR-head
// deduped forever. Pin the fix: the first duplicate event attaches the floor
// (EXPIRE LT) to the persistent mark, the mark self-frees after one window,
// and the next event re-admits the PR-head with a normally-expiring mark.
func TestRedis_ReEvalFloorAdoptsPreFloorMark(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	key := prKey("p:", "ns", "k", 7, "head")
	// Seed what a pre-floor bridge wrote: RFC3339Nano timestamp, no expiry.
	seedMark(t, mr, key, time.Now().Add(-time.Hour).Format(time.RFC3339Nano))

	// The mark still dedupes this event, but the floor is now attached.
	if markPRNew(t, c, "ns", "k", 7, "head", 15*time.Minute) {
		t.Fatal("pre-floor mark must still dedupe the event that adopts it")
	}
	if mr.TTL(key) <= 0 {
		t.Fatal("pre-floor mark must carry the re-eval expiry after its next event")
	}
	// One window later the mark has expired and the next event re-admits.
	mr.FastForward(15*time.Minute + time.Second)
	if !markPRNew(t, c, "ns", "k", 7, "head", 15*time.Minute) {
		t.Fatal("expired pre-floor mark must be re-admitted")
	}
	if mr.TTL(key) <= 0 {
		t.Fatal("re-admitted mark must expire normally, not regress to persistent")
	}
}

// EXPIRE LT must not extend marks that already carry a shorter expiry: a duplicate
// event halfway through the window must NOT push the re-eval out by resetting
// the countdown (Flux re-fires every few minutes — a refreshed TTL would mean
// the floor never elapses on a busy Kustomization).
func TestRedis_ReEvalFloorDoesNotRefreshExistingExpiry(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	key := prKey("p:", "ns", "k", 7, "head")
	if !markPRNew(t, c, "ns", "k", 7, "head", 15*time.Minute) {
		t.Fatal("first call must be new")
	}
	mr.FastForward(10 * time.Minute)
	if markPRNew(t, c, "ns", "k", 7, "head", 15*time.Minute) {
		t.Fatal("duplicate inside the window must dedupe")
	}
	if ttl := mr.TTL(key); ttl > 5*time.Minute {
		t.Fatalf("duplicate event must not reset the countdown: remaining ttl = %v, want <= 5m", ttl)
	}
}

// A mark written while the floor was unset carries the long persistence
// backstop. Enabling the floor must lower it to one window, or the PR-head
// would stay deduped until the backstop runs out.
func TestRedis_ReEvalFloorLowersBackstopExpiry(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	key := prKey("p:", "ns", "k", 7, "head")
	seedMark(t, mr, key, time.Now().Add(-time.Hour).Format(time.RFC3339Nano))
	mr.SetTTL(key, 720*time.Hour)

	if markPRNew(t, c, "ns", "k", 7, "head", 15*time.Minute) {
		t.Fatal("backstop mark must still dedupe the event that lowers it")
	}
	if ttl := mr.TTL(key); ttl <= 0 || ttl > 15*time.Minute {
		t.Fatalf("backstop expiry must be lowered to the floor, got ttl %v", ttl)
	}
	mr.FastForward(15*time.Minute + time.Second)
	if !markPRNew(t, c, "ns", "k", 7, "head", 15*time.Minute) {
		t.Fatal("mark must be re-admitted one window later")
	}
}

// With the floor disabled (ttl 0) the migration path must stay dormant: a
// pre-floor persistent mark keeps deduping and gains no expiry.
func TestRedis_NoFloorLeavesPreFloorMarkPersistent(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	key := prKey("p:", "ns", "k", 7, "head")
	seedMark(t, mr, key, time.Now().Add(-time.Hour).Format(time.RFC3339Nano))

	if markPRNew(t, c, "ns", "k", 7, "head", 0) {
		t.Fatal("persistent mark must dedupe when the floor is off")
	}
	if mr.TTL(key) != 0 {
		t.Fatalf("floor off must not attach an expiry, got ttl %v", mr.TTL(key))
	}
}

// Replicas racing over the same pre-floor mark: EXPIRE LT is idempotent, so
// nobody is admitted while the mark stands, and after it expires the SETNX
// race has exactly one winner — no duplicate-analysis storm at either stage.
func TestRedis_ConcurrentPreFloorAdoption(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", time.Second)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	key := prKey("p:", "ns", "k", 7, "head")
	seedMark(t, mr, key, time.Now().Add(-time.Hour).Format(time.RFC3339Nano))

	const goroutines = 32
	race := func() int {
		results := make(chan bool, goroutines)
		for range goroutines {
			go func() {
				isNew, err := c.MarkPRIfNew("ns", "k", 7, "head", 15*time.Minute)
				if err != nil {
					t.Errorf("MarkPRIfNew: %v", err)
				}
				results <- isNew
			}()
		}
		wins := 0
		for range goroutines {
			if <-results {
				wins++
			}
		}
		return wins
	}

	if wins := race(); wins != 0 {
		t.Fatalf("standing pre-floor mark must admit nobody, got %d winners", wins)
	}
	if mr.TTL(key) <= 0 {
		t.Fatal("racing adopters must have attached the expiry")
	}
	mr.FastForward(15*time.Minute + time.Second)
	if wins := race(); wins != 1 {
		t.Fatalf("expected exactly 1 winner after the mark expired, got %d", wins)
	}
}

// seedMark writes a raw admission entry the way a pre-floor bridge (or a
// foreign writer) would have, bypassing the Cache API.
func seedMark(t *testing.T, mr *miniredis.Miniredis, key, val string) {
	t.Helper()
	if err := mr.Set(key, val); err != nil {
		t.Fatalf("miniredis Set(%s): %v", key, err)
	}
}

// The Redis-backed re-eval counter increments atomically per head and carries
// a TTL that is refreshed on every call — including calls made while the cap
// is already exceeded — so an actively re-firing head can't shed its spent
// budget by letting the counter expire.
func TestRedis_IncrPRReEvalCountsAndRefreshesTTL(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	key := prKey("p:", "ns", "k", 7, "head") + ":reevals"

	if got := c.IncrPRReEval("ns", "k", 7, "head", 30*time.Minute); got != 1 {
		t.Fatalf("first incr = %d, want 1", got)
	}
	if mr.TTL(key) <= 0 {
		t.Fatal("counter must carry a TTL so quiet heads self-clean")
	}
	mr.FastForward(10 * time.Minute)
	if got := c.IncrPRReEval("ns", "k", 7, "head", 30*time.Minute); got != 2 {
		t.Fatalf("second incr = %d, want 2", got)
	}
	if ttl := mr.TTL(key); ttl <= 20*time.Minute {
		t.Fatalf("each incr must refresh the counter TTL, remaining = %v", ttl)
	}
	// A quiet head's counter expires; a revived head starts a fresh budget.
	mr.FastForward(31 * time.Minute)
	if got := c.IncrPRReEval("ns", "k", 7, "head", 30*time.Minute); got != 1 {
		t.Fatalf("expired counter must restart at 1, got %d", got)
	}
}

// Redis-backed peek: GET without INCR, 0 on missing key.
func TestRedis_PRReEvalCountPeek(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	if got := c.PRReEvalCount("ns", "k", 7, "head"); got != 0 {
		t.Fatalf("missing counter must peek 0, got %d", got)
	}
	c.IncrPRReEval("ns", "k", 7, "head", 30*time.Minute)
	if got := c.PRReEvalCount("ns", "k", 7, "head"); got != 1 {
		t.Fatalf("peek = %d, want 1", got)
	}
	if got := c.PRReEvalCount("ns", "k", 7, "head"); got != 1 {
		t.Fatalf("second peek = %d, want 1 (no increment)", got)
	}
}

// The WithMaxTTL backstop gives every "keep forever" record an expiry — new
// admission marks without a re-eval floor, marks written before the backstop
// existed (attached via EXPIRE LT on their next hit), outcome and label
// records — while an explicit TTL wins.
func TestRedis_MaxTTLBackstop(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	c.WithMaxTTL(time.Hour)

	if !markPRNew(t, c, "ns", "k", 1, "head", 0) {
		t.Fatal("first mark must be new")
	}
	if got := mr.TTL(prKey("p:", "ns", "k", 1, "head")); got != time.Hour {
		t.Errorf("no-floor mark TTL = %s, want the 1h backstop", got)
	}
	if !markPRNew(t, c, "ns", "k", 2, "head", 5*time.Minute) {
		t.Fatal("first mark must be new")
	}
	if got := mr.TTL(prKey("p:", "ns", "k", 2, "head")); got != 5*time.Minute {
		t.Errorf("floored mark TTL = %s, want the 5m floor", got)
	}

	legacy := prKey("p:", "ns", "k", 3, "head")
	seedMark(t, mr, legacy, time.Now().Add(-time.Hour).Format(time.RFC3339Nano))
	if markPRNew(t, c, "ns", "k", 3, "head", 0) {
		t.Fatal("existing mark must dedupe")
	}
	if got := mr.TTL(legacy); got != time.Hour {
		t.Errorf("pre-backstop mark TTL after a hit = %s, want the 1h backstop", got)
	}

	c.RecordPROutcome("ns", "k", 1, "head", "success", 0)
	if got := mr.TTL(prKey("p:", "ns", "k", 1, "head") + ":outcome"); got != time.Hour {
		t.Errorf("outcome record TTL = %s, want the 1h backstop", got)
	}
	c.PutScopeOutcome("o", "r", 1, "head", "ns/k", "success", 0)
	if got := mr.TTL("p:label:o/r:pr1:head"); got != time.Hour {
		t.Errorf("label record TTL = %s, want the 1h backstop", got)
	}
}

// ExpirePR turns a standing mark into a cooldown: Flux re-fires stay deduped
// until it lapses, then the next event re-admits the PR-head.
func TestRedis_ExpirePRCooldown(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	if !markPRNew(t, c, "ns", "k", 7, "head", 0) {
		t.Fatal("first mark must be new")
	}
	c.ExpirePR("ns", "k", 7, "head", 2*time.Minute)
	if got := mr.TTL(prKey("p:", "ns", "k", 7, "head")); got != 2*time.Minute {
		t.Fatalf("cooldown TTL = %s, want 2m", got)
	}
	if markPRNew(t, c, "ns", "k", 7, "head", 0) {
		t.Fatal("mark must dedupe during the cooldown")
	}
	mr.FastForward(2*time.Minute + time.Second)
	if !markPRNew(t, c, "ns", "k", 7, "head", 0) {
		t.Fatal("mark must re-admit once the cooldown lapsed")
	}

	c.ExpirePR("ns", "k", 7, "head", 0)
	if !markPRNew(t, c, "ns", "k", 7, "head", 0) {
		t.Fatal("a zero cooldown must release the mark like ForgetPR")
	}
}

// A rate-limit cooldown longer than the re-eval floor must run out in full:
// a duplicate event during it must not lower it to the floor, or the PR-head
// would be re-admitted before GitHub's limit resets.
func TestRedis_ReEvalFloorKeepsLongerCooldown(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	key := prKey("p:", "ns", "k", 7, "head")
	if !markPRNew(t, c, "ns", "k", 7, "head", 15*time.Minute) {
		t.Fatal("first mark must be new")
	}
	c.ExpirePR("ns", "k", 7, "head", time.Hour)
	mr.FastForward(5 * time.Minute)
	if markPRNew(t, c, "ns", "k", 7, "head", 15*time.Minute) {
		t.Fatal("mark must dedupe during the cooldown")
	}
	if ttl := mr.TTL(key); ttl != 55*time.Minute {
		t.Fatalf("cooldown must keep its remaining 55m, got ttl %v", ttl)
	}
}

// ExpirePR caps a cooldown at MaxCooldown, so the floor migration can tell
// cooldowns from pre-floor marks.
func TestRedis_ExpirePRCapsCooldown(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	if !markPRNew(t, c, "ns", "k", 7, "head", 0) {
		t.Fatal("first mark must be new")
	}
	c.ExpirePR("ns", "k", 7, "head", 3*time.Hour)
	if got := mr.TTL(prKey("p:", "ns", "k", 7, "head")); got != dedupe.MaxCooldown {
		t.Fatalf("cooldown TTL = %s, want MaxCooldown %s", got, dedupe.MaxCooldown)
	}
}

// Available costs nothing while admission writes succeed, reports an outage
// after a failed write, and recovers as soon as the server answers again.
func TestRedis_AvailableProbe(t *testing.T) {
	t.Parallel()
	mr := miniredis.RunT(t)
	c, err := dedupe.NewRedis("redis://"+mr.Addr(), "", "", "p:", 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	if !c.Available() {
		t.Fatal("fresh cache must be available")
	}
	mr.SetError("LOADING simulated outage")
	if _, err := c.MarkPRIfNew("ns", "k", 1, "head", 0); err == nil {
		t.Fatal("MarkPRIfNew must fail during the outage")
	}
	if c.Available() {
		t.Fatal("must report unavailable while the server errors")
	}
	mr.SetError("")
	if !c.Available() {
		t.Fatal("must report available once the server answers")
	}
	if !markPRNew(t, c, "ns", "k", 1, "head", 0) {
		t.Fatal("admission must work again after recovery")
	}
}

// A roster that can't be read is not an empty roster: ReadPRScopes surfaces
// the error, so the label gate can hold flux-success instead of taking "no
// known scopes" as "every scope reported". PRScopes stays best-effort.
func TestRedis_ReadPRScopesSurfacesReadError(t *testing.T) {
	t.Parallel()
	c, mr := newRedis(t)
	c.AddPRScope("o", "r", 1, "apps/web", 0)
	c.AddPRScope("o", "r", 1, "infra/db", 0)
	if got, err := c.ReadPRScopes("o", "r", 1); err != nil || len(got) != 2 {
		t.Fatalf("ReadPRScopes = %v, %v; want both scopes, nil", got, err)
	}

	mr.SetError("LOADING simulated outage")
	if got, err := c.ReadPRScopes("o", "r", 1); err == nil {
		t.Fatalf("ReadPRScopes during an outage = %v, nil; want an error", got)
	}
	if got := c.PRScopes("o", "r", 1); len(got) != 0 {
		t.Fatalf("PRScopes during an outage = %v, want empty (best-effort)", got)
	}
}

// A PR's head visit (head + epoch) behaves the same on both backends: nothing
// recorded at first, and the latest visit wins.
func TestPRHeadEpoch_RoundTrip(t *testing.T) {
	redisCache, _ := newRedis(t)
	for name, c := range map[string]*dedupe.Cache{"memory": dedupe.NewNoExpiry(16), "redis": redisCache} {
		t.Run(name, func(t *testing.T) {
			if _, _, ok, err := c.PRHeadEpoch("o", "r", 42); ok || err != nil {
				t.Fatalf("PRHeadEpoch before any visit = (ok %v, err %v), want nothing recorded", ok, err)
			}
			_ = c.SetPRHeadEpoch("o", "r", 42, "h1", "", 0)
			_ = c.SetPRHeadEpoch("o", "r", 42, "h2", "e1", 0)
			if head, epoch, ok, err := c.PRHeadEpoch("o", "r", 42); !ok || err != nil || head != "h2" || epoch != "e1" {
				t.Fatalf("PRHeadEpoch = (%q, %q, %v, %v), want the latest visit (h2, e1)", head, epoch, ok, err)
			}

		})
	}
}

// In memory, a PR's recorded visit has its own LRU: per-head label state for
// other PRs can't evict it while its admission marks are still held.
func TestPRHeadEpoch_SurvivesLabelStateChurn(t *testing.T) {
	c := dedupe.NewNoExpiry(4)
	_ = c.SetPRHeadEpoch("o", "r", 42, "h2", "e1", 0)
	for pr := 1; pr <= 10; pr++ {
		c.PutScopeOutcome("o", "r", pr, "h", "ns/k", "success", 0)
		c.AddPRScope("o", "r", pr, "ns/k", 0)
	}
	if head, epoch, ok, err := c.PRHeadEpoch("o", "r", 42); !ok || err != nil || head != "h2" || epoch != "e1" {
		t.Fatalf("PRHeadEpoch after label-state churn = (%q, %q, %v, %v), want the visit kept", head, epoch, ok, err)
	}
}

// A visit's expiry is only ever extended: records written under longer
// settings (a lowered DEDUPE_PR_REEVAL_TTL) are still keyed by the visits it
// holds, so neither a new visit nor a renewal under shorter settings may let
// it lapse before them. A longer renewal extends it as usual.
func TestPRHeadEpoch_ExpiryIsNeverShortened(t *testing.T) {
	c, mr := newRedis(t)
	key := "flux-ai-bridge:dedupe:label:o/r:pr42:head"
	_ = c.SetPRHeadEpoch("o", "r", 42, "h1", "", 30*24*time.Hour)
	if got := mr.TTL(key); got != 30*24*time.Hour {
		t.Fatalf("new visit TTL = %v, want 30 days", got)
	}
	_ = c.SetPRHeadEpoch("o", "r", 42, "h2", "e2", 7*24*time.Hour)
	c.TouchPRHeadEpoch("o", "r", 42, 7*24*time.Hour)
	if got := mr.TTL(key); got != 30*24*time.Hour {
		t.Errorf("visit TTL after shorter settings = %v, want the 30 days kept", got)
	}
	c.TouchPRHeadEpoch("o", "r", 42, 40*24*time.Hour)
	if got := mr.TTL(key); got != 40*24*time.Hour {
		t.Errorf("visit TTL after a longer renewal = %v, want 40 days", got)
	}
	c.TouchPRHeadEpoch("o", "r", 7, time.Hour) // no visit: nothing to renew
	if mr.Exists("flux-ai-bridge:dedupe:label:o/r:pr7:head") {
		t.Error("renewing a missing visit created it")
	}
}

// A head's set is kept per head, across visits, until the head de-scopes or
// retires a Kustomization. Filling it only where entries are absent can't
// bring back a retired one, while a report can. An unreadable set reports the
// backend error.
func TestHeadScopes_KeptPerHeadUntilDropped(t *testing.T) {
	r, mr := newRedis(t)
	for name, c := range map[string]*dedupe.Cache{"memory": dedupe.NewNoExpiry(16), "redis": r} {
		t.Run(name, func(t *testing.T) {
			read := func(head string) map[string]bool {
				t.Helper()
				got, err := c.ReadHeadScopes("o", "r", 42, head)
				if err != nil {
					t.Fatalf("ReadHeadScopes(%s): %v", head, err)
				}
				return got
			}
			if got := read("h1"); len(got) != 0 {
				t.Fatalf("a head never seen has a set: %v", got)
			}
			_ = c.AddHeadScope("o", "r", 42, "H1", "ns/api", 0)
			_ = c.AddHeadScope("o", "r", 42, "h1", "ns/web", 0)
			_ = c.AddHeadScope("o", "r", 42, "h1", "ns/old", 0)
			_ = c.AddHeadScope("o", "r", 42, "h2", "ns/api", 0)
			c.PutScopeOutcome("o", "r", 42, "h1", "ns/other", "success", 0) // a visit's outcomes
			if err := c.RemoveHeadScope("o", "r", 42, "h2", "ns/api"); err != nil {
				t.Fatalf("RemoveHeadScope: %v", err)
			}
			if err := c.RetireHeadScope("o", "r", 42, "h1", "ns/old", 0); err != nil {
				t.Fatalf("RetireHeadScope: %v", err)
			}
			if err := c.WriteHeadScopes("o", "r", 42, "h1", map[string]bool{"ns/old": false, "ns/db": true}, true, 0); err != nil {
				t.Fatalf("WriteHeadScopes: %v", err)
			}
			want := map[string]bool{"ns/api": false, "ns/web": false, "ns/old": true, "ns/db": true}
			if got := read("h1"); !maps.Equal(got, want) {
				t.Errorf("ReadHeadScopes(h1) = %v, want %v", got, want)
			}
			if got := read("h2"); len(got) != 0 {
				t.Errorf("ReadHeadScopes(h2) = %v, want none", got)
			}
			_ = c.AddHeadScope("o", "r", 42, "h1", "ns/old", 0) // it reported after all
			if got := read("h1"); got["ns/old"] {
				t.Errorf("a report didn't replace the retirement: %v", got)
			}
		})
	}
	mr.SetError("LOADING")
	if _, err := r.ReadHeadScopes("o", "r", 42, "h1"); err == nil {
		t.Error("ReadHeadScopes on an outage returned no error")
	}
}

// Label state (a head's outcomes, the PR roster, a head's set) is only ever
// given a longer expiry: after DEDUPE_PR_REEVAL_TTL is lowered, writes and
// renewals under the shorter setting must not let it lapse before the
// admission marks written under the longer one, which keep heads skipped and
// rely on it.
func TestLabelState_ExpiryIsNeverShortened(t *testing.T) {
	c, mr := newRedis(t)
	long, short := 30*24*time.Hour, 7*24*time.Hour
	c.PutScopeOutcome("o", "r", 42, "h1", "ns/api", "success", long)
	c.AddPRScope("o", "r", 42, "ns/api", long)
	_ = c.AddHeadScope("o", "r", 42, "h1", "ns/api", long)

	c.PutScopeOutcome("o", "r", 42, "h1", "ns/web", "success", short)
	c.TouchScopeOutcomes("o", "r", 42, "h1", short)
	c.AddPRScope("o", "r", 42, "ns/web", short)
	c.TouchPRScopes("o", "r", 42, short)
	_ = c.AddHeadScope("o", "r", 42, "h1", "ns/web", short)
	for _, k := range mr.Keys() {
		if got := mr.TTL(k); got != long {
			t.Errorf("%s TTL = %v after shorter settings, want %v kept", k, got, long)
		}
	}
}

// Replicas renewing label state with different settings at once (a rolling
// change of DEDUPE_PR_REEVAL_TTL) can't shorten its expiry from a stale PTTL
// read: the server compares against the current expiry. A new map gets the
// expiry, and so does one on a server without EXPIRE NX/GT, where a plain
// EXPIRE decided from the read is all there is.
func TestLabelState_StaleReadDoesNotShortenTheExpiry(t *testing.T) {
	long, short := 30*24*time.Hour, 7*24*time.Hour
	c, mr := newRedis(t)
	key := "flux-ai-bridge:dedupe:label:o/r:pr42:h1"
	c.PutScopeOutcome("o", "r", 42, "h1", "ns/api", "success", long)
	// This replica read one hour left before another renewed it to 30 days.
	if err := c.WriteLabelStateAfterRead("o/r:pr42:h1", "ns/web", "success", time.Hour, short); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := mr.TTL(key); got != long {
		t.Errorf("TTL after a write from a stale read = %v, want %v kept", got, long)
	}
	if err := c.WriteLabelStateAfterRead("o/r:pr42:h2", "ns/web", "success", -2, short); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := mr.TTL("flux-ai-bridge:dedupe:label:o/r:pr42:h2"); got != short {
		t.Errorf("TTL of a new map = %v, want %v", got, short)
	}

	c.DisableExpireGT()
	c.PutScopeOutcome("o", "r", 42, "h1", "ns/db", "success", short)
	if got := mr.TTL(key); got != long {
		t.Errorf("TTL after a shorter write without EXPIRE GT = %v, want %v kept", got, long)
	}
	c.PutScopeOutcome("o", "r", 42, "h3", "ns/db", "success", short)
	if got := mr.TTL("flux-ai-bridge:dedupe:label:o/r:pr42:h3"); got != short {
		t.Errorf("TTL of a new map without EXPIRE GT = %v, want %v", got, short)
	}
}

// A PR without a recorded visit may be one whose visit was lost. In memory,
// once the visits LRU evicted a visit, a first visit gets an epoch naming the
// eviction count, so it can't reuse the records of a visit recorded before.
// Redis keeps the plain head key (its visits outlive their records), so the
// records written before an upgrade stay valid.
func TestFirstVisitEpoch_NamesVisitEvictions(t *testing.T) {
	c := dedupe.NewNoExpiry(2)
	for pr := 1; pr <= 2; pr++ {
		_ = c.SetPRHeadEpoch("o", "r", pr, "h", "", 0)
	}
	if got := c.FirstVisitEpoch(); got != "" {
		t.Fatalf("FirstVisitEpoch before any eviction = %q, want \"\"", got)
	}
	_ = c.SetPRHeadEpoch("o", "r", 3, "h", "", 0) // evicts PR 1's visit
	first := c.FirstVisitEpoch()
	if first == "" {
		t.Fatal("FirstVisitEpoch after an eviction = \"\", want an epoch of its own")
	}
	_ = c.SetPRHeadEpoch("o", "r", 4, "h", "", 0) // evicts PR 2's visit
	if got := c.FirstVisitEpoch(); got == first || got == "" {
		t.Errorf("FirstVisitEpoch after a second eviction = %q, want one differing from %q", got, first)
	}

	r, _ := newRedis(t)
	for pr := 1; pr <= 10; pr++ {
		_ = r.SetPRHeadEpoch("o", "r", pr, "h", "", 0)
	}
	if got := r.FirstVisitEpoch(); got != "" {
		t.Errorf("Redis FirstVisitEpoch = %q, want \"\" (the plain head key)", got)
	}
}

// In memory, the roster and a head's outcomes share the label-state LRU with
// every other PR's. A skipped head touches them, so the LRU keeps them while
// other PRs' label state comes and goes; evicted, the roster would read as
// empty and let a partial head look complete.
func TestTouchLabelState_KeepsInMemoryEntries(t *testing.T) {
	c := dedupe.NewNoExpiry(4)
	c.AddPRScope("o", "r", 42, "ns/a", 0)
	c.AddPRScope("o", "r", 42, "ns/b", 0)
	c.PutScopeOutcome("o", "r", 42, "h1", "ns/a", "failure", 0)
	for pr := 1; pr <= 10; pr++ {
		c.PutScopeOutcome("o", "r", pr, "h", "ns/k", "success", 0)
		c.TouchPRScopes("o", "r", 42, 0)
		c.TouchScopeOutcomes("o", "r", 42, "h1", 0)
	}
	if got := c.PRScopes("o", "r", 42); len(got) != 2 {
		t.Errorf("roster after churn = %v, want both scopes kept", got)
	}
	if got := c.ScopeOutcomes("o", "r", 42, "h1"); got["ns/a"] != "failure" {
		t.Errorf("outcomes after churn = %v, want them kept", got)
	}
}
