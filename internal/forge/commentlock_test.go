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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/forgetest"
)

// parkFirstCreate sets a hook on fake: once armed, the first comment create
// (by any replica) closes parked and is held for hold.
func parkFirstCreate(fake *forgetest.FakeDriver, armed, taken *atomic.Bool, parked chan struct{}, hold time.Duration) {
	fake.SetHook(func(_ context.Context, c forgetest.Call) error {
		if c.Method == "CreateComment" && c.PR == 42 && armed.Load() && taken.CompareAndSwap(false, true) {
			close(parked)
			time.Sleep(hold)
		}
		return nil
	})
}

// Two replicas posting different states for the same PR and scope at once
// (two heads of one PR, handled by different pods) both read the same
// comment record. Unserialized, both create a comment and both delete the
// same predecessor, so one new comment is never swept and the PR keeps two
// verdicts. The swap must run under a cross-replica lock, so the second
// replica swaps the first one's comment.
func TestPostOrUpdateComment_SerializesSwapsAcrossReplicas(t *testing.T) {
	mr, replicaA, replicaB := labelReplicas(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	var armed, taken atomic.Bool
	parked := make(chan struct{})
	parkFirstCreate(fake, &armed, &taken, parked, 300*time.Millisecond)
	a := newTestCommenter(fake, forge.Options{Cache: replicaA})
	b := newTestCommenter(fake, forge.Options{Cache: replicaB})

	if err := a.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "state 0"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	armed.Store(true)

	doneA := make(chan error, 1)
	go func() { doneA <- a.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "state 1") }()
	waitClosed(t, parked, "replica A never created its comment")
	doneB := make(chan error, 1)
	go func() { doneB <- b.PostOrUpdateComment(ctx, "owner", "repo", "apps", "api", 42, "state 2") }()

	if err := recvErr(t, doneA, "replica A"); err != nil {
		t.Fatalf("replica A: %v", err)
	}
	if err := recvErr(t, doneB, "replica B"); err != nil {
		t.Fatalf("replica B: %v", err)
	}
	live := fake.Comments(42)
	if len(live) != 1 {
		t.Fatalf("want one comment after both swaps, got %d: %v", len(live), live)
	}
	for _, cm := range live {
		if !strings.HasSuffix(cm.Body, "state 2") {
			t.Fatalf("live comment = %q, want the later post (state 2)", cm.Body)
		}
	}
	if mr.Exists("fc:last-comment:owner/repo/42/apps/api:lock") {
		t.Error("the comment lock was not released")
	}
}
