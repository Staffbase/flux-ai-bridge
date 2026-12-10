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

package forge

import (
	"context"
	"fmt"
	"strconv"
)

// ListPRFiles returns each file changed by a pull request. Used by the
// processor to decide whether a PR's changes affect any resource the
// Kustomization manages — see processor.filterPRs for the
// inventory-membership rule.
func (c *Commenter) ListPRFiles(ctx context.Context, owner, repo string, pr PRInfo) ([]PRFile, error) {
	// A PR's changed-file set is fixed for a given head commit — it only
	// changes when the PR gets new commits (→ new head SHA). So cache it
	// keyed by head, immutable (no TTL). This matters a lot: filterPRs calls
	// this for every candidate PR on EVERY event (before the per-PR dedup),
	// and the parent walk can surface many candidates — without the cache,
	// each is a fresh paginated GET /pulls/{n}/files per event, a major
	// chunk of the rate-limit budget on a busy repo. We only cache when the
	// head SHA is known (empty → always fetch, never cache a stale list).
	fetch := func() ([]PRFile, error) {
		files, err := c.driver.ListPRFiles(ctx, owner, repo, pr)
		if err != nil {
			return nil, fmt.Errorf("list pr files: %w", err)
		}
		return files, nil
	}
	if pr.HeadSHA == "" {
		return fetch()
	}
	// Immutable per head → no TTL. An entry cached before PreviousPath was
	// recorded is refetched.
	cacheKey := repoKey("pr-files", owner, repo, strconv.Itoa(pr.Number), pr.HeadSHA)
	return cachedJSON(ctx, c.cache, cacheKey, "pr_files", 0, func(files []PRFile) bool { return !missingPreviousPath(files) }, fetch)
}

// missingPreviousPath reports whether a cached file list predates PreviousPath:
// a rename without it. Such an entry is refetched rather than served.
func missingPreviousPath(files []PRFile) bool {
	for _, f := range files {
		if f.Status == "renamed" && f.PreviousPath == "" {
			return true
		}
	}
	return false
}

// FileResourceIDs returns the inventory IDs of the Kubernetes resources
// declared in the PR file content ref names (a PRFile.ContentRef), going
// through the fetchcache. It is the only PR-file entry point the pipeline
// uses (PR ↔ inventory matching).
//
// We cache the DERIVED IDs (`blobrefs2:<owner>/<repo>/<ref>`), never the raw
// manifest bytes. Two wins over the old raw-blob cache:
//   - space: a few short `<ns>_<name>_<group>_<Kind>` strings instead of a
//     full file;
//   - safety: GitOps manifests can carry Secret/ConfigMap bodies, and we no
//     longer copy that content into Redis — only resource coordinates, which
//     aren't sensitive.
//
// The ref is content-addressed (GitHub: the blob SHA; immutable), so the
// derived IDs are immutable too; the cache entry never needs a TTL. On a
// cache miss the raw content is fetched and parsed via the injected
// blobParser, then discarded.
func (c *Commenter) FileResourceIDs(ctx context.Context, owner, repo, ref string) ([]string, error) {
	if ref == "" {
		return nil, nil
	}
	if c.blobParser == nil {
		return nil, fmt.Errorf("blob resource parser not configured")
	}
	// "2": entries now carry the parser's unparseable sentinel; older ones
	// don't, so they must not be read back. Derived from an immutable blob →
	// no TTL.
	return cachedJSON(ctx, c.cache, repoKey("blobrefs2", owner, repo, ref), "blobrefs", 0, nil, func() ([]string, error) {
		content, err := c.driver.FileContent(ctx, owner, repo, ref)
		if err != nil {
			return nil, err
		}
		return c.blobParser(content), nil
	})
}

// BaseFileResourceIDs returns the inventory IDs declared in a file as it exists
// at ref (a PR's base commit) — the file's state BEFORE the PR. The caller
// diffs this against the head-blob IDs to find resources a `modified` file
// removed in place (commented out, or a YAML doc deleted while the file lives
// on), which FileResourceIDs over the head content alone can't see.
//
// ref is an immutable commit SHA, so (ref, path) → IDs is immutable and cached
// without a TTL, like FileResourceIDs. A file absent at ref (added by the PR,
// or the path never existed) yields an empty set, not an error — there is
// simply nothing to diff. Parsing reuses the injected blobParser, so the raw
// manifest bytes are never cached.
func (c *Commenter) BaseFileResourceIDs(ctx context.Context, owner, repo, path, ref string) ([]string, error) {
	if ref == "" || path == "" {
		return nil, nil
	}
	if c.blobParser == nil {
		return nil, fmt.Errorf("blob resource parser not configured")
	}
	// "2": see FileResourceIDs. ref is an immutable commit SHA → no TTL.
	cacheKey := repoKey("basefileids2", owner, repo, ref, path)
	return cachedJSON(ctx, c.cache, cacheKey, "basefileids", 0, nil, func() ([]string, error) {
		content, found, err := c.driver.FileAtRef(ctx, owner, repo, path, ref)
		if err != nil || !found {
			return nil, err
		}
		return c.blobParser(content), nil
	})
}
