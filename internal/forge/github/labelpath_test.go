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
	"strings"
	"sync"
	"testing"

	"github.com/staffbase/flux-ai-bridge/internal/forge"
)

// Label names with path-significant characters must reach GitHub as one
// escaped path segment — unescaped, `status/ok` deletes `.../labels/status/ok`
// (404, read as "not on the PR", so the stale label stays) and `wip#1` is cut
// at the fragment.
func TestSetPRLabels_EscapesLabelNamesInPath(t *testing.T) {
	var mu sync.Mutex
	var deleted []string
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v3/repos/owner/repo/issues/42/labels", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode([]any{})
	})
	mux.HandleFunc("/api/v3/repos/owner/repo/issues/42/labels/", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		deleted = append(deleted, strings.TrimPrefix(r.URL.EscapedPath(), "/api/v3/repos/owner/repo/issues/42/labels/"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	cm := newCommenterWithOptions(t, mux, forge.Options{PRLabelSuccess: "status/ok", PRLabelFailure: "wip#1", PRLabelWarning: "needs look"})
	// OutcomeNone removes all three, so every name goes through the DELETE path.
	if err := cm.SetPRLabels(context.Background(), "owner", "repo", 42, "h1", forge.OutcomeNone); err != nil {
		t.Fatalf("SetPRLabels: %v", err)
	}
	want := map[string]bool{"status%2Fok": true, "wip%231": true, "needs%20look": true}
	if len(deleted) != len(want) {
		t.Fatalf("DELETE paths = %v, want %v", deleted, want)
	}
	for _, p := range deleted {
		if !want[p] {
			t.Errorf("unexpected DELETE path segment %q; want one of %v", p, want)
		}
	}
}
