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
	"path"
	"strconv"
	"sync"
	"testing"

	"github.com/staffbase/flux-ai-bridge/internal/fetchcache"
	bridgegithub "github.com/staffbase/flux-ai-bridge/internal/github"
)

// deletedCommentPR is a fake GitHub PR #42 whose bridge comment can be
// deleted by someone else: comments get increasing IDs, and a deleted one
// answers 404 like GitHub does.
type deletedCommentPR struct {
	mu      sync.Mutex
	nextID  int64
	live    map[int64]string
	created int
	gets    int // GETs of a single comment
	// getStatus, when set, is the HTTP status every single-comment GET answers.
	getStatus int
}

func newDeletedCommentPR(t *testing.T) (*deletedCommentPR, *bridgegithub.Commenter) {
	t.Helper()
	pr := &deletedCommentPR{nextID: 100, live: map[int64]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v3/repos/owner/repo/issues/42/comments", func(w http.ResponseWriter, r *http.Request) {
		pr.mu.Lock()
		defer pr.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			list := []any{}
			for id, body := range pr.live {
				list = append(list, map[string]any{"user": appUser, "id": float64(id), "body": body})
			}
			_ = json.NewEncoder(w).Encode(list)
		case http.MethodPost:
			var in struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&in)
			id := pr.nextID
			pr.nextID++
			pr.live[id] = in.Body
			pr.created++
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"user": appUser, "id": float64(id), "body": in.Body})
		}
	})
	mux.HandleFunc("/api/v3/repos/owner/repo/issues/comments/", func(w http.ResponseWriter, r *http.Request) {
		pr.mu.Lock()
		defer pr.mu.Unlock()
		id, _ := strconv.ParseInt(path.Base(r.URL.Path), 10, 64)
		switch r.Method {
		case http.MethodGet:
			pr.gets++
			if pr.getStatus != 0 {
				w.WriteHeader(pr.getStatus)
				return
			}
			body, ok := pr.live[id]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"user": appUser, "id": float64(id), "body": body})
		case http.MethodDelete:
			if _, ok := pr.live[id]; !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			delete(pr.live, id)
			w.WriteHeader(http.StatusNoContent)
		}
	})
	return pr, newCommenterWithOptions(t, mux, bridgegithub.Options{Cache: fetchcache.NewLRU(64)})
}

// deleteAll removes every comment, as a person deleting the bridge's comment
// on GitHub would; the commenter's record still names it.
func (pr *deletedCommentPR) deleteAll() {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	pr.live = map[int64]string{}
}

// counts returns how many comments were created and how many single-comment
// GETs were made.
func (pr *deletedCommentPR) counts() (created, gets int) {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	return pr.created, pr.gets
}

func postFirst(t *testing.T, c *bridgegithub.Commenter) {
	t.Helper()
	if err := c.PostOrUpdateCommentKeyed(context.Background(), "owner", "repo", "flux-system", "podinfo", 42, "❌ failing", "state A"); err != nil {
		t.Fatalf("first post: %v", err)
	}
}

// A comment deleted on GitHub must not count as current just because the
// record of the last delivery still matches the state: otherwise the PR keeps
// its verdict label with no comment until the state changes. The delivery
// that follows posts it again without asking GitHub a second time, because
// the record was dropped.
func TestCommentCurrent_DeletedCommentIsPostedAgain(t *testing.T) {
	pr, c := newDeletedCommentPR(t)
	ctx := context.Background()
	postFirst(t, c)
	if !c.CommentCurrent(ctx, "owner", "repo", "flux-system", "podinfo", 42, "state A") {
		t.Fatal("precondition: the delivered comment is current")
	}

	pr.deleteAll()
	_, getsBefore := pr.counts()
	if c.CommentCurrent(ctx, "owner", "repo", "flux-system", "podinfo", 42, "state A") {
		t.Fatal("a deleted comment must not count as current")
	}
	if err := c.PostOrUpdateCommentKeyed(ctx, "owner", "repo", "flux-system", "podinfo", 42, "❌ failing, re-worded", "state A"); err != nil {
		t.Fatalf("delivery: %v", err)
	}
	created, gets := pr.counts()
	if created != 2 {
		t.Errorf("want the deleted comment posted again, created=%d", created)
	}
	if gets-getsBefore != 1 {
		t.Errorf("want one lookup (the record is dropped after the 404), got %d", gets-getsBefore)
	}
}

// Only a 404 means the comment is gone. Any other failure to read it keeps
// trusting the record, so a GitHub hiccup doesn't re-run the analysis and
// repost an unchanged state, on either path.
func TestCommentCurrent_ReadFailureKeepsComment(t *testing.T) {
	pr, c := newDeletedCommentPR(t)
	ctx := context.Background()
	postFirst(t, c)
	pr.mu.Lock()
	pr.getStatus = http.StatusBadGateway
	pr.mu.Unlock()

	if !c.CommentCurrent(ctx, "owner", "repo", "flux-system", "podinfo", 42, "state A") {
		t.Fatal("a failed read must keep the comment current")
	}
	if err := c.PostOrUpdateCommentKeyed(ctx, "owner", "repo", "flux-system", "podinfo", 42, "❌ failing, re-worded", "state A"); err != nil {
		t.Fatalf("delivery: %v", err)
	}
	if created, _ := pr.counts(); created != 1 {
		t.Errorf("a failed read must not repost, created=%d", created)
	}
}

// A delivery for an unchanged state whose comment was deleted on GitHub posts
// it again instead of skipping on the record, also when CommentCurrent wasn't
// asked first.
func TestPostOrUpdateCommentKeyed_RepostsDeletedComment(t *testing.T) {
	pr, c := newDeletedCommentPR(t)
	ctx := context.Background()
	postFirst(t, c)

	pr.deleteAll()
	if err := c.PostOrUpdateCommentKeyed(ctx, "owner", "repo", "flux-system", "podinfo", 42, "❌ failing, re-worded", "state A"); err != nil {
		t.Fatalf("second post: %v", err)
	}
	pr.mu.Lock()
	defer pr.mu.Unlock()
	if pr.created != 2 || len(pr.live) != 1 {
		t.Fatalf("want the deleted comment posted again: created=%d live=%d", pr.created, len(pr.live))
	}
}

// A changed state swaps without looking the old comment up first: the lookup
// is only for the unchanged-state skip.
func TestPostOrUpdateCommentKeyed_ChangedStateSkipsLookup(t *testing.T) {
	pr, c := newDeletedCommentPR(t)
	postFirst(t, c)
	if err := c.PostOrUpdateCommentKeyed(context.Background(), "owner", "repo", "flux-system", "podinfo", 42, "✅ fixed", "state B"); err != nil {
		t.Fatalf("swap: %v", err)
	}
	if created, gets := pr.counts(); created != 2 || gets != 0 {
		t.Errorf("want a swap without a lookup, created=%d gets=%d", created, gets)
	}
}
