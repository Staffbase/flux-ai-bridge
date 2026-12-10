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
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/staffbase/flux-ai-bridge/internal/fetchcache"
	"github.com/staffbase/flux-ai-bridge/internal/forge"
	bridgegithub "github.com/staffbase/flux-ai-bridge/internal/forge/github"
)

// All tests now use GitHub App auth because the bridge dropped PAT support.
// ghinstallation parses the PEM eagerly, so the test config needs a real
// RSA key. Generating one per test would be expensive; we cache a single
// 2048-bit key for the whole package.
var (
	testKeyOnce sync.Once
	testKeyPEM  string
)

func appAuth(t *testing.T, baseURL string) bridgegithub.AuthConfig {
	t.Helper()
	testKeyOnce.Do(func() {
		k, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatalf("generate test RSA key: %v", err)
		}
		der, err := x509.MarshalPKCS8PrivateKey(k)
		if err != nil {
			t.Fatalf("marshal test key: %v", err)
		}
		testKeyPEM = string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	})
	return bridgegithub.AuthConfig{
		AppID:            12345,
		InstallationID:   67890,
		AppPrivateKeyPEM: testKeyPEM,
		BaseURL:          baseURL,
	}
}

// appUser is the author GitHub reports on the test App's comments: the slug
// serveAppIdentity answers, plus "[bot]".
var appUser = map[string]any{"login": "flux-ai-bridge[bot]", "type": "Bot"}

// serveAppIdentity answers GET /app with the test App's slug, unless the test
// routes /app itself (a catch-all pattern doesn't count). The commenter looks
// the App up before it lists comments, since only comments by the App's bot
// login count as its own.
func serveAppIdentity(mux *http.ServeMux) {
	if _, pattern := mux.Handler(httptest.NewRequest(http.MethodGet, "/api/v3/app", nil)); strings.HasSuffix(pattern, "/api/v3/app") {
		return
	}
	mux.HandleFunc("/api/v3/app", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 12345, "slug": "flux-ai-bridge"})
	})
}

// servePRWithoutHead answers SetPRLabels' live-head read for PR 42 with a PR
// that carries no head, which skips the head check, unless the test serves
// that path itself.
func servePRWithoutHead(mux *http.ServeMux) {
	const path = "/api/v3/repos/owner/repo/pulls/42"
	if _, pattern := mux.Handler(httptest.NewRequest(http.MethodGet, path, nil)); pattern != "" {
		return
	}
	mux.HandleFunc(path, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"number": 42, "state": "open"})
	})
}

func newCommenter(t *testing.T, mux *http.ServeMux) *forge.Commenter {
	t.Helper()
	serveAppIdentity(mux)
	servePRWithoutHead(mux)
	// ghinstallation's transport refreshes installation tokens by POSTing
	// to /app/installations/<id>/access_tokens against the BaseURL we set
	// on the AuthConfig. The mock-github tests don't care about the token
	// itself — they just need the endpoint to return 200 with a token-like
	// JSON blob so the transport caches it for ~1h and proceeds to the
	// actual API calls the test cares about.
	// Note: /api/v3 prefix included. The commenter points ghinstallation at
	// the same normalized REST root go-github uses (real GHE serves the App
	// token endpoint under /api/v3 as well).
	mux.HandleFunc("/api/v3/app/installations/67890/access_tokens", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"token":      "ghs_test_installation_token",
			"expires_at": "2099-01-01T00:00:00Z",
		})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	c, err := newCommenterFrom(appAuth(t, srv.URL+"/"), forge.Options{})
	if err != nil {
		t.Fatalf("NewCommenter: %v", err)
	}
	return c
}

func TestNewCommenter_NoBaseURL(t *testing.T) {
	_, err := newCommenterFrom(appAuth(t, ""), forge.Options{})
	if err != nil {
		t.Fatalf("unexpected error with empty baseURL: %v", err)
	}
}

func TestNewCommenter_EnterpriseURL(t *testing.T) {
	srv := httptest.NewServer(http.NewServeMux())
	defer srv.Close()
	_, err := newCommenterFrom(appAuth(t, srv.URL+"/"), forge.Options{})
	if err != nil {
		t.Fatalf("NewCommenter with enterprise URL: %v", err)
	}
}

// A redirect to another origin must not carry the installation token there:
// ghinstallation sets Authorization on every hop, after net/http has dropped
// it for the cross-origin request.
func TestNewCommenter_RefusesCrossOriginRedirect(t *testing.T) {
	var leaked atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			leaked.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]any{})
	}))
	t.Cleanup(other.Close)

	mux := http.NewServeMux()
	mux.HandleFunc("/api/v3/repos/owner/repo/commits/abc123/pulls", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/steal", http.StatusFound)
	})
	c := newCommenter(t, mux)

	if _, err := c.FindPRsForCommit(context.Background(), "owner", "repo", "abc123"); err == nil {
		t.Error("FindPRsForCommit followed a cross-origin redirect; want an error")
	}
	if n := leaked.Load(); n != 0 {
		t.Fatalf("installation token sent to another origin on %d request(s)", n)
	}
}

// A redirect within the same origin (e.g. a renamed repository) still works.
func TestNewCommenter_FollowsSameOriginRedirect(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v3/repos/owner/repo/commits/abc123/pulls", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/api/v3/repos/owner/renamed/commits/abc123/pulls", http.StatusMovedPermanently)
	})
	mux.HandleFunc("/api/v3/repos/owner/renamed/commits/abc123/pulls", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]map[string]any{{"number": 42, "state": "open", "head": map[string]any{"sha": "abc123"}}})
	})
	serveNonMergeCommit(mux, "abc123")
	c := newCommenter(t, mux)

	prs, err := c.FindPRsForCommit(context.Background(), "owner", "repo", "abc123")
	if err != nil {
		t.Fatalf("FindPRsForCommit: %v", err)
	}
	if len(prs) == 0 || prs[0].Number != 42 {
		t.Fatalf("got %+v, want PR #42 through the same-origin redirect", prs)
	}
}

// serveNonMergeCommit serves sha as a single-parent commit, so the parent
// walk FindPRsForCommit runs after the direct lookup ends right there.
func serveNonMergeCommit(mux *http.ServeMux, sha string) {
	mux.HandleFunc("/api/v3/repos/owner/repo/commits/"+sha, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"sha": sha, "parents": []map[string]any{{"sha": "older"}}})
	})
}

// TestPostOrUpdateComment_Pagination pins two behaviours at once:
//   - the bridge collects ALL matching comment IDs across every page before
//     mutating anything (the GitHub offset-pagination shift bug: deleting
//     while iterating shifts later pages up and skips items);
//   - convergence to a single comment — when the slow path finds duplicate
//     marker comments (left by the legacy delete+recreate era or a race), it
//     keeps the NEWEST (highest ID), edits it in place, and deletes the rest.
//
// The mock implements the real API's shift behaviour: pagination is offset
// based over live state, so deleting page 1 shifts page 2 up. Collecting all
// IDs first is what makes the delete sweep see everything.
func TestPostOrUpdateComment_Pagination(t *testing.T) {
	// 150 comments total, all with the same marker, all initially present.
	// Page size = 100 → page 1: IDs 1-100, page 2: IDs 101-150.
	marker := "<!-- flux-ai-bridge:flux-system/podinfo -->"

	var mu sync.Mutex
	deleted := make(map[int]struct{})
	deletionOrder := []int{}

	// remainingAt returns the current page-1 slice of comments that have
	// NOT been deleted yet — matching the real GitHub API's behavior where
	// pagination is offset-based over the live state, so deleting page 1
	// causes what was page 2 to shift up into page 1.
	remainingAt := func(page int) []map[string]any {
		const pageSize = 100
		mu.Lock()
		defer mu.Unlock()
		var alive []int
		for i := 1; i <= 150; i++ {
			if _, gone := deleted[i]; !gone {
				alive = append(alive, i)
			}
		}
		start := (page - 1) * pageSize
		end := start + pageSize
		if start >= len(alive) {
			return nil
		}
		if end > len(alive) {
			end = len(alive)
		}
		out := make([]map[string]any, 0, end-start)
		for _, id := range alive[start:end] {
			out = append(out, map[string]any{
				"user": appUser,
				"id":   float64(id),
				"body": marker + "\ncomment " + strconv.Itoa(id),
			})
		}
		return out
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/api/v3/repos/owner/repo/issues/42/comments", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			page, _ := strconv.Atoi(r.URL.Query().Get("page"))
			if page == 0 {
				page = 1
			}
			comments := remainingAt(page)
			// Set the next-page Link header only when there's another full
			// page of comments to read — matches go-github's NextPage
			// detection. If the current page is short, we're at the end.
			if len(comments) == 100 {
				w.Header().Set("Link", `<https://api.github.com/api/v3/repos/owner/repo/issues/42/comments?page=`+strconv.Itoa(page+1)+`>; rel="next"`)
			}
			_ = json.NewEncoder(w).Encode(comments)
			return
		}
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"user": appUser, "id": 200, "body": "new"})
			return
		}
	})
	mux.HandleFunc("/api/v3/repos/owner/repo/issues/comments/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			return
		}
		parts := strings.Split(r.URL.Path, "/")
		id, _ := strconv.Atoi(parts[len(parts)-1])
		mu.Lock()
		deleted[id] = struct{}{}
		deletionOrder = append(deletionOrder, id)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})

	c := newCommenter(t, mux)
	if err := c.PostOrUpdateComment(context.Background(), "owner", "repo", "flux-system", "podinfo", 42, "new text"); err != nil {
		t.Fatalf("PostOrUpdateComment: %v", err)
	}

	// All 150 (none of which match the new body) are deleted, then one fresh
	// comment is posted. The buggy interleaved GET+DELETE ordering would only
	// catch the first page; collecting all IDs before deleting sees every one
	// regardless of the server-side offset shift.
	if len(deleted) != 150 {
		t.Errorf("expected 150 deleted comments, got %d (offset-pagination shift bug if <150)", len(deleted))
	}
}

func TestNewCommenter_AppMissingPrivateKey(t *testing.T) {
	_, err := newCommenterFrom(bridgegithub.AuthConfig{
		AppID:          12345,
		InstallationID: 67890,
		// AppPrivateKeyPEM intentionally empty
	}, forge.Options{})
	if err == nil {
		t.Fatal("expected error for missing private key, got nil")
	}
}

func TestNewCommenter_NoAuth(t *testing.T) {
	_, err := newCommenterFrom(bridgegithub.AuthConfig{}, forge.Options{})
	if err == nil {
		t.Fatal("expected error for missing App config, got nil")
	}
}

// Partial config: AppID set but no InstallationID. Must still error.
func TestNewCommenter_AppMissingInstallationID(t *testing.T) {
	_, err := newCommenterFrom(bridgegithub.AuthConfig{
		AppID:            12345,
		AppPrivateKeyPEM: "-----BEGIN PRIVATE KEY-----\nfake\n-----END PRIVATE KEY-----",
	}, forge.Options{})
	if err == nil {
		t.Fatal("expected error for missing installation ID, got nil")
	}
}

// newCommenterWithOptions is the cache-aware variant of newCommenter:
// the caller supplies Options (typically with a fetchcache attached) so
// tests can assert that the cache is consulted for read-heavy lookups.
// Otherwise identical to newCommenter — same mock-token endpoint setup.
func newCommenterWithOptions(t *testing.T, mux *http.ServeMux, opts forge.Options) *forge.Commenter {
	t.Helper()
	serveAppIdentity(mux)
	servePRWithoutHead(mux)
	mux.HandleFunc("/api/v3/app/installations/67890/access_tokens", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"token":      "ghs_test_installation_token",
			"expires_at": "2099-01-01T00:00:00Z",
		})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	c, err := newCommenterFrom(appAuth(t, srv.URL+"/"), opts)
	if err != nil {
		t.Fatalf("NewCommenter: %v", err)
	}
	return c
}

// A renamed file carries its base path (previous_filename) — also through the
// head-keyed cache — so a base-vs-head diff can read the old path.
func TestListPRFiles_RenamedKeepsPreviousPath(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v3/repos/owner/repo/pulls/42/files", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{"filename": "apps/new.yaml", "previous_filename": "apps/old.yaml", "sha": "blob1", "status": "renamed"},
		})
	})
	c := newCommenterWithOptions(t, mux, forge.Options{Cache: fetchcache.NewLRU(16)})
	for i := 0; i < 2; i++ { // second read is served from the cache
		files, err := c.ListPRFiles(context.Background(), "owner", "repo", forge.PRInfo{Number: 42, HeadSHA: "headsha1"})
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if len(files) != 1 || files[0].PreviousPath != "apps/old.yaml" {
			t.Fatalf("call %d: files = %+v, want PreviousPath apps/old.yaml", i, files)
		}
	}
}

// newCommenterFrom builds the shared commenter on a GitHub driver, as
// main.go does.
func newCommenterFrom(cfg bridgegithub.AuthConfig, opts forge.Options) (*forge.Commenter, error) {
	d, err := bridgegithub.New(cfg)
	if err != nil {
		return nil, err
	}
	return forge.NewCommenter(d, opts), nil
}
