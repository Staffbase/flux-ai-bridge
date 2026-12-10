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
	"testing"

	"github.com/staffbase/flux-ai-bridge/internal/fetchcache"
	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/forgetest"
)

// firstContentRef is the ContentRef the fake gives the first file content it
// is seeded with.
const firstContentRef = "content-1"

// TestListPRFiles_CachesByHeadSHA pins the per-head file-list cache: repeated
// ListPRFiles for the same (PR, head) must hit the upstream API once. Without
// it, filterPRs re-lists files for every candidate PR on every event — a
// major rate-limit drain on a busy repo. With an empty head SHA the result is
// NOT cached (we never key a stale list under a missing head).
func TestListPRFiles_CachesByHeadSHA(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{PRs: []forgetest.SeedPR{{
		PRInfo: forge.PRInfo{Number: 42, State: "open"},
		Files:  []forgetest.SeedFile{{Path: "apps/podinfo/release.yaml", Status: "modified", Content: "kind: HelmRelease"}},
	}}})
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(16)})
	ctx := context.Background()

	for i := 0; i < 4; i++ {
		files, err := c.ListPRFiles(ctx, "owner", "repo", forge.PRInfo{Number: 42, HeadSHA: "headsha1"})
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if len(files) != 1 || files[0].ContentRef != firstContentRef {
			t.Fatalf("call %d: files = %+v", i, files)
		}
	}
	if got := fake.Calls("ListPRFiles"); got != 1 {
		t.Errorf("expected 1 ListFiles API call across 4 reads of the same head; got %d", got)
	}

	// A different head SHA is a distinct key → one more fetch.
	if _, err := c.ListPRFiles(ctx, "owner", "repo", forge.PRInfo{Number: 42, HeadSHA: "headsha2"}); err != nil {
		t.Fatalf("new-head call: %v", err)
	}
	if got := fake.Calls("ListPRFiles"); got != 2 {
		t.Errorf("expected a fresh fetch for a new head SHA; got %d total", got)
	}

	// Empty head SHA must NOT be served from (or written to) cache.
	before := fake.Calls("ListPRFiles")
	for i := 0; i < 2; i++ {
		if _, err := c.ListPRFiles(ctx, "owner", "repo", forge.PRInfo{Number: 42, HeadSHA: ""}); err != nil {
			t.Fatalf("empty-head call %d: %v", i, err)
		}
	}
	if got := fake.Calls("ListPRFiles"); got != before+2 {
		t.Errorf("empty head SHA must bypass the cache (2 fetches); got %d (before %d)", got, before)
	}
}

// A file list cached before PreviousPath existed has renames without it: it
// is refetched instead of served, so the rename's base path is known.
func TestListPRFiles_RefetchesLegacyRenameEntry(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{PRs: []forgetest.SeedPR{{
		PRInfo: forge.PRInfo{Number: 42, State: "open"},
		Files:  []forgetest.SeedFile{{Path: "apps/new.yaml", PreviousPath: "apps/old.yaml", Status: "renamed", Content: "kind: ConfigMap"}},
	}}})
	cache := fetchcache.NewLRU(16)
	cache.Put(context.Background(), "pr-files:owner/repo/42/headsha1",
		[]byte(`[{"Path":"apps/new.yaml","ContentRef":"blob1","Status":"renamed"}]`), 0)
	c := newTestCommenter(fake, forge.Options{Cache: cache})
	files, err := c.ListPRFiles(context.Background(), "owner", "repo", forge.PRInfo{Number: 42, HeadSHA: "headsha1"})
	if err != nil {
		t.Fatal(err)
	}
	if apiCalls := fake.Calls("ListPRFiles"); apiCalls != 1 || len(files) != 1 || files[0].PreviousPath != "apps/old.yaml" {
		t.Errorf("apiCalls=%d files=%+v, want one refetch with PreviousPath apps/old.yaml", apiCalls, files)
	}
}

// TestBlobResourceIDs_CachesDerivedIDs pins the cache behaviour after the
// switch from caching raw blob bytes to caching only the DERIVED resource
// IDs. Five reads of the same blob SHA must hit the upstream API exactly once
// AND parse exactly once — the derived IDs are content-addressed (immutable)
// so subsequent reads come from cache. The raw manifest bytes are never
// stored (only the parser's output is), keeping file contents out of Redis.
func TestBlobResourceIDs_CachesDerivedIDs(t *testing.T) {
	var parseCalls int
	fake := forgetest.NewFakeDriver(forgetest.Seed{PRs: []forgetest.SeedPR{{
		PRInfo: forge.PRInfo{Number: 42, State: "open"},
		Files:  []forgetest.SeedFile{{Path: "apps/app.yaml", Status: "modified", Content: "hello"}},
	}}})
	c := newTestCommenter(fake, forge.Options{
		Cache: fetchcache.NewLRU(64),
		BlobResourceParser: func([]byte) []string {
			parseCalls++
			return []string{"default_app_apps_Deployment"}
		},
	})

	ctx := context.Background()
	files, err := c.ListPRFiles(ctx, "owner", "repo", forge.PRInfo{Number: 42, HeadSHA: "headsha1"})
	if err != nil || len(files) != 1 {
		t.Fatalf("ListPRFiles = %+v, %v; want the seeded file", files, err)
	}
	ref := files[0].ContentRef
	for i := 0; i < 5; i++ {
		ids, err := c.FileResourceIDs(ctx, "owner", "repo", ref)
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if len(ids) != 1 || ids[0] != "default_app_apps_Deployment" {
			t.Errorf("call %d: ids = %v, want [default_app_apps_Deployment]", i, ids)
		}
	}
	if blobCalls := fake.Calls("FileContent"); blobCalls != 1 {
		t.Errorf("expected 1 upstream blob fetch across 5 cached reads, got %d", blobCalls)
	}
	if parseCalls != 1 {
		t.Errorf("expected the parser to run once (then served from the derived-ID cache), got %d", parseCalls)
	}
}

// BaseFileResourceIDs fetches a file at a git ref (the PR base) via the contents
// API, parses it, and caches the derived IDs by (ref, path). A 404 (file absent
// at base) is an empty result, not an error.
func TestBaseFileResourceIDs(t *testing.T) {
	var parseCalls int
	fake := forgetest.NewFakeDriver(forgetest.Seed{
		Trees: map[string]map[string]string{"base-sha": {"policies/p.yaml": "hello"}},
	})
	fake.SetHook(func(_ context.Context, call forgetest.Call) error {
		if call.Method == "FileAtRef" && call.SHA != "base-sha" {
			t.Errorf("expected ref=base-sha, got %q", call.SHA)
		}
		return nil
	})

	c := newTestCommenter(fake, forge.Options{
		Cache: fetchcache.NewLRU(64),
		BlobResourceParser: func([]byte) []string {
			parseCalls++
			return []string{"_my-policy_kyverno.io_ClusterPolicy"}
		},
	})
	ctx := context.Background()

	// Present file: parsed once, then served from the (ref,path) cache.
	for i := 0; i < 3; i++ {
		ids, err := c.BaseFileResourceIDs(ctx, "owner", "repo", "policies/p.yaml", "base-sha")
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if len(ids) != 1 || ids[0] != "_my-policy_kyverno.io_ClusterPolicy" {
			t.Errorf("call %d: ids = %v", i, ids)
		}
	}
	if contentCalls := fake.Calls("FileAtRef"); contentCalls != 1 || parseCalls != 1 {
		t.Errorf("expected 1 contents fetch + 1 parse across 3 cached reads, got contents=%d parse=%d", contentCalls, parseCalls)
	}

	// Absent at base → empty, no error.
	ids, err := c.BaseFileResourceIDs(ctx, "owner", "repo", "policies/gone.yaml", "base-sha")
	if err != nil {
		t.Fatalf("404 should not error: %v", err)
	}
	if len(ids) != 0 {
		t.Errorf("absent-at-base file should yield no IDs, got %v", ids)
	}

	// Empty ref → no fetch, no IDs.
	before := fake.Calls("FileAtRef")
	if ids, err := c.BaseFileResourceIDs(ctx, "owner", "repo", "policies/p.yaml", ""); err != nil || ids != nil {
		t.Errorf("empty ref: ids=%v err=%v, want (nil, nil)", ids, err)
	}
	if got := fake.Calls("FileAtRef"); got != before {
		t.Errorf("empty ref must not fetch; FileAtRef calls %d → %d", before, got)
	}
}

// TestBlobResourceIDs_NoParserErrors guards the misconfiguration: without a
// parser wired, BlobResourceIDs must error rather than silently return no
// declared resources (which would drop every PR from inventory matching).
func TestBlobResourceIDs_NoParserErrors(t *testing.T) {
	fake := forgetest.NewFakeDriver(forgetest.Seed{})
	c := newTestCommenter(fake, forge.Options{Cache: fetchcache.NewLRU(8)})
	if _, err := c.FileResourceIDs(context.Background(), "owner", "repo", "abc123"); err == nil {
		t.Fatal("expected an error when no BlobResourceParser is configured")
	}
}
