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
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/forgetest"
	bridgegithub "github.com/staffbase/flux-ai-bridge/internal/forge/github"
)

// fakeGitHub serves a forgetest.FakeDriver as GitHub's REST API (the
// /api/v3 root of GitHub Enterprise), so the GitHub driver runs against the
// same state, hooks and call log as the shared code's tests. A hook's
// forge.RateLimitError comes back as GitHub's rate-limit response, and
// forge.ErrNotFound as a 404.
type fakeGitHub struct {
	fake *forgetest.FakeDriver
	srv  *httptest.Server
}

// newFakeGitHub starts the server and returns it with a GitHub driver
// pointed at it.
func newFakeGitHub(t *testing.T, fake *forgetest.FakeDriver) (*fakeGitHub, *bridgegithub.Driver) {
	t.Helper()
	g := &fakeGitHub{fake: fake}
	g.srv = httptest.NewServer(g.mux())
	t.Cleanup(g.srv.Close)
	d, err := bridgegithub.New(appAuth(t, g.srv.URL+"/"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return g, d
}

func (g *fakeGitHub) mux() *http.ServeMux {
	const repo = "/api/v3/repos/{owner}/{repo}"
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v3/app/installations/{id}/access_tokens", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusCreated, map[string]any{"token": "ghs_test_installation_token", "expires_at": "2099-01-01T00:00:00Z"})
	})
	mux.HandleFunc("GET /api/v3/app", func(w http.ResponseWriter, r *http.Request) {
		login, err := g.fake.Identity(r.Context())
		if writeErr(w, err) {
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"id": 12345, "slug": strings.TrimSuffix(login, "[bot]")})
	})
	mux.HandleFunc("GET "+repo, func(w http.ResponseWriter, r *http.Request) {
		branch, err := g.fake.DefaultBranch(r.Context(), owner(r), repoName(r))
		if writeErr(w, err) {
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"default_branch": branch})
	})
	mux.HandleFunc("GET "+repo+"/commits/{sha}/pulls", func(w http.ResponseWriter, r *http.Request) {
		prs, err := g.fake.ListPRsForCommit(r.Context(), owner(r), repoName(r), r.PathValue("sha"))
		if writeErr(w, err) {
			return
		}
		out := make([]map[string]any, 0, len(prs))
		for _, pr := range prs {
			out = append(out, prJSON(pr))
		}
		writePage(w, r, out)
	})
	mux.HandleFunc("GET "+repo+"/commits/{sha}", func(w http.ResponseWriter, r *http.Request) {
		sha := r.PathValue("sha")
		parents, err := g.fake.CommitParents(r.Context(), owner(r), repoName(r), sha)
		if writeErr(w, err) {
			return
		}
		ps := make([]map[string]any, 0, len(parents))
		for _, p := range parents {
			ps = append(ps, map[string]any{"sha": p})
		}
		writeJSON(w, http.StatusOK, map[string]any{"sha": sha, "parents": ps})
	})
	mux.HandleFunc("GET "+repo+"/compare/{basehead}", func(w http.ResponseWriter, r *http.Request) {
		base, head, _ := strings.Cut(r.PathValue("basehead"), "...")
		g.compare(w, r, base, head)
	})
	mux.HandleFunc("GET "+repo+"/pulls/{n}", func(w http.ResponseWriter, r *http.Request) {
		n, _ := strconv.Atoi(r.PathValue("n"))
		head, err := g.fake.PRHead(r.Context(), owner(r), repoName(r), n)
		if writeErr(w, err) {
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"number": n, "state": "open", "head": map[string]any{"sha": head}})
	})
	mux.HandleFunc("GET "+repo+"/pulls/{n}/files", func(w http.ResponseWriter, r *http.Request) {
		n, _ := strconv.Atoi(r.PathValue("n"))
		files, err := g.fake.ListPRFiles(r.Context(), owner(r), repoName(r), forge.PRInfo{Number: n})
		if writeErr(w, err) {
			return
		}
		out := make([]map[string]any, 0, len(files))
		for _, f := range files {
			file := map[string]any{"filename": f.Path, "sha": f.ContentRef, "status": f.Status}
			if f.PreviousPath != "" {
				file["previous_filename"] = f.PreviousPath
			}
			out = append(out, file)
		}
		writePage(w, r, out)
	})
	// The more specific pattern wins over /issues/{n}/{rest...}.
	mux.HandleFunc(repo+"/issues/comments/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, _ := strconv.ParseInt(r.PathValue("id"), 10, 64)
		switch r.Method {
		case http.MethodGet:
			if err := g.fake.GetComment(r.Context(), owner(r), repoName(r), id); writeErr(w, err) {
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"id": id})
		case http.MethodDelete:
			if err := g.fake.DeleteComment(r.Context(), owner(r), repoName(r), id); writeErr(w, err) {
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}
	})
	mux.HandleFunc(repo+"/issues/{n}/{rest...}", func(w http.ResponseWriter, r *http.Request) {
		n, _ := strconv.Atoi(r.PathValue("n"))
		g.issue(w, r, n, r.PathValue("rest"))
	})
	mux.HandleFunc("GET "+repo+"/git/blobs/{sha}", func(w http.ResponseWriter, r *http.Request) {
		content, err := g.fake.FileContent(r.Context(), owner(r), repoName(r), r.PathValue("sha"))
		if writeErr(w, err) {
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"content": base64.StdEncoding.EncodeToString(content), "encoding": "base64"})
	})
	mux.HandleFunc("GET "+repo+"/contents/{path...}", func(w http.ResponseWriter, r *http.Request) {
		path := r.PathValue("path")
		content, found, err := g.fake.FileAtRef(r.Context(), owner(r), repoName(r), path, r.URL.Query().Get("ref"))
		if writeErr(w, err) {
			return
		}
		if !found {
			writeErr(w, forge.NotFound(errors.New("no file")))
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"type": "file", "path": path, "encoding": "base64",
			"content": base64.StdEncoding.EncodeToString(content),
		})
	})
	return mux
}

// compare answers base...head with the status and merge base GitHub
// reports. GitHub answers both in one request; the fake needs three calls
// (MergeBase and IsAncestor both ways), so a hook on any of them fails the
// whole compare.
func (g *fakeGitHub) compare(w http.ResponseWriter, r *http.Request, base, head string) {
	ctx, o, rp := r.Context(), owner(r), repoName(r)
	mergeBase, err := g.fake.MergeBase(ctx, o, rp, base, head)
	if writeErr(w, err) {
		return
	}
	ahead, err := g.fake.IsAncestor(ctx, o, rp, base, head)
	if writeErr(w, err) {
		return
	}
	behind, err := g.fake.IsAncestor(ctx, o, rp, head, base)
	if writeErr(w, err) {
		return
	}
	status := "diverged"
	switch {
	case ahead && behind:
		status = "identical"
	case ahead:
		status = "ahead"
	case behind:
		status = "behind"
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": status, "merge_base_commit": map[string]any{"sha": mergeBase}})
}

// issue serves /issues/{n}/comments and /issues/{n}/labels[/{name}].
func (g *fakeGitHub) issue(w http.ResponseWriter, r *http.Request, n int, rest string) {
	ctx, o, rp := r.Context(), owner(r), repoName(r)
	switch {
	case rest == "comments" && r.Method == http.MethodGet:
		comments, err := g.fake.ListComments(ctx, o, rp, n)
		if writeErr(w, err) {
			return
		}
		out := make([]map[string]any, 0, len(comments))
		for _, c := range comments {
			out = append(out, commentJSON(c))
		}
		writePage(w, r, out)
	case rest == "comments" && r.Method == http.MethodPost:
		var in struct {
			Body string `json:"body"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		id, err := g.fake.CreateComment(ctx, o, rp, n, in.Body)
		if writeErr(w, err) {
			return
		}
		// Answer with the stored comment, not another Identity call, so the
		// fake's call log has one entry per driver call.
		created := forge.Comment{ID: id, Body: in.Body}
		for _, c := range g.fake.Comments(n) {
			if c.ID == id {
				created = c
			}
		}
		writeJSON(w, http.StatusCreated, commentJSON(created))
	case rest == "labels" && r.Method == http.MethodPost:
		var names []string
		_ = json.NewDecoder(r.Body).Decode(&names)
		if err := g.fake.AddLabels(ctx, o, rp, n, names); writeErr(w, err) {
			return
		}
		writeJSON(w, http.StatusOK, []any{})
	case strings.HasPrefix(rest, "labels/") && r.Method == http.MethodDelete:
		// The driver escapes the name and PathValue unescapes it, so a "/"
		// in it comes through whole.
		name := strings.TrimPrefix(rest, "labels/")
		if err := g.fake.RemoveLabel(ctx, o, rp, n, name); writeErr(w, err) {
			return
		}
		writeJSON(w, http.StatusOK, []any{})
	default:
		http.NotFound(w, r)
	}
}

func owner(r *http.Request) string    { return r.PathValue("owner") }
func repoName(r *http.Request) string { return r.PathValue("repo") }

func prJSON(pr forge.PRInfo) map[string]any {
	labels := make([]map[string]any, 0, len(pr.Labels))
	for _, l := range pr.Labels {
		labels = append(labels, map[string]any{"name": l})
	}
	out := map[string]any{
		"number": pr.Number, "state": pr.State, "labels": labels,
		"head": map[string]any{"sha": pr.HeadSHA}, "base": map[string]any{"sha": pr.BaseSHA},
	}
	if pr.Merged {
		out["merged_at"] = "2026-01-01T00:00:00Z"
	}
	return out
}

// commentJSON reports an authorless comment (a human's) as type "User".
func commentJSON(c forge.Comment) map[string]any {
	user := map[string]any{"login": c.Author, "type": "Bot"}
	if c.Author == "" {
		user = map[string]any{"login": "someone", "type": "User"}
	}
	return map[string]any{"id": c.ID, "body": c.Body, "user": user}
}

// writePage writes one page of items (per_page, default 30) and a Link
// header to the next page, as GitHub paginates.
func writePage(w http.ResponseWriter, r *http.Request, items []map[string]any) {
	q := r.URL.Query()
	page, _ := strconv.Atoi(q.Get("page"))
	page = max(page, 1)
	perPage, _ := strconv.Atoi(q.Get("per_page"))
	if perPage <= 0 {
		perPage = 30
	}
	start := min((page-1)*perPage, len(items))
	end := min(start+perPage, len(items))
	if end < len(items) {
		next := *r.URL
		q.Set("page", strconv.Itoa(page+1))
		next.RawQuery = q.Encode()
		w.Header().Set("Link", `<http://`+r.Host+next.String()+`>; rel="next"`)
	}
	writeJSON(w, http.StatusOK, items[start:end])
}

// writeErr writes err as GitHub's response for it and reports whether there
// was one.
func writeErr(w http.ResponseWriter, err error) bool {
	if err == nil {
		return false
	}
	var rl *forge.RateLimitError
	switch {
	case errors.As(err, &rl) && rl.RetryAfter > 0:
		w.Header().Set("Retry-After", strconv.Itoa(int(rl.RetryAfter/time.Second)))
		writeJSON(w, http.StatusForbidden, map[string]any{
			"message":           "You have exceeded a secondary rate limit.",
			"documentation_url": "https://docs.github.com/rest/overview/rate-limits-for-the-rest-api#about-secondary-rate-limits",
		})
	case errors.As(err, &rl):
		reset := rl.Reset
		if reset.IsZero() {
			reset = time.Now().Add(time.Hour)
		}
		w.Header().Set("X-RateLimit-Limit", "5000")
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		writeJSON(w, http.StatusForbidden, map[string]any{"message": "API rate limit exceeded"})
	case errors.Is(err, forge.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]any{"message": "Not Found"})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]any{"message": err.Error()})
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func TestDriver_Contract(t *testing.T) {
	forgetest.RunDriverContract(t, func(t *testing.T, seed forgetest.Seed) forge.Driver {
		_, d := newFakeGitHub(t, forgetest.NewFakeDriver(seed))
		return d
	})
}
