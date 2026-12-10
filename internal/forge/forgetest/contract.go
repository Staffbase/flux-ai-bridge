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

// Package forgetest helps test code built on forge.Driver: FakeDriver is an
// in-memory forge for the Commenter's tests, and RunDriverContract is the
// suite every real driver must pass.
package forgetest

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"

	"github.com/staffbase/flux-ai-bridge/internal/forge"
)

// The contract's repository.
const (
	Owner = "owner"
	Repo  = "repo"
)

// Seed is the repository state a driver under contract must serve. A setup
// function loads it into whatever backs the driver (a fake server, a real
// forge in a container) and returns the driver.
type Seed struct {
	DefaultBranch string
	// Branches maps a branch name to its tip.
	Branches map[string]string
	// Parents maps a commit to its parents, in order.
	Parents map[string][]string
	PRs     []SeedPR
	// Trees maps a commit to the files at that commit: path → content.
	Trees map[string]map[string]string
}

// SeedPR is a pull request in the seeded repository.
type SeedPR struct {
	forge.PRInfo
	// Commits are the commits on the PR's branch: ListPRsForCommit returns
	// the PR for each of them.
	Commits []string
	Files   []SeedFile
}

// SeedFile is a file a PR changes. Content is the file at the PR's head, or
// for a removed file its content before the PR.
type SeedFile struct {
	Path         string
	PreviousPath string
	Status       string
	Content      string
}

// RunDriverContract runs the behaviour the Commenter relies on against the
// driver setup returns. Each subtest calls setup with the state it needs.
func RunDriverContract(t *testing.T, setup func(t *testing.T, seed Seed) forge.Driver) {
	t.Helper()
	ctx := context.Background()

	t.Run("comments get increasing IDs and the driver's identity", func(t *testing.T) {
		d := setup(t, Seed{PRs: []SeedPR{{PRInfo: forge.PRInfo{Number: 7, State: "open"}}}})
		login, err := d.Identity(ctx)
		if err != nil || login == "" {
			t.Fatalf("Identity = %q, %v; want a login", login, err)
		}
		first, err := d.CreateComment(ctx, Owner, Repo, 7, "first")
		if err != nil {
			t.Fatalf("CreateComment: %v", err)
		}
		second, err := d.CreateComment(ctx, Owner, Repo, 7, "second")
		if err != nil {
			t.Fatalf("CreateComment: %v", err)
		}
		if second <= first {
			t.Errorf("comment IDs %d then %d; want increasing", first, second)
		}
		got, err := d.ListComments(ctx, Owner, Repo, 7)
		if err != nil {
			t.Fatalf("ListComments: %v", err)
		}
		want := []forge.Comment{{ID: first, Body: "first", Author: login}, {ID: second, Body: "second", Author: login}}
		if !slices.Equal(sortedComments(got), want) {
			t.Errorf("ListComments = %+v; want %+v", got, want)
		}
		if err := d.GetComment(ctx, Owner, Repo, first); err != nil {
			t.Errorf("GetComment(live) = %v; want nil", err)
		}
	})

	t.Run("a deleted comment is not found", func(t *testing.T) {
		d := setup(t, Seed{PRs: []SeedPR{{PRInfo: forge.PRInfo{Number: 7, State: "open"}}}})
		id, err := d.CreateComment(ctx, Owner, Repo, 7, "gone soon")
		if err != nil {
			t.Fatalf("CreateComment: %v", err)
		}
		if err := d.DeleteComment(ctx, Owner, Repo, id); err != nil {
			t.Fatalf("DeleteComment: %v", err)
		}
		if err := d.GetComment(ctx, Owner, Repo, id); !errors.Is(err, forge.ErrNotFound) {
			t.Errorf("GetComment(deleted) = %v; want ErrNotFound", err)
		}
		if err := d.DeleteComment(ctx, Owner, Repo, id); !errors.Is(err, forge.ErrNotFound) {
			t.Errorf("DeleteComment(deleted) = %v; want ErrNotFound", err)
		}
		got, err := d.ListComments(ctx, Owner, Repo, 7)
		if err != nil || len(got) != 0 {
			t.Errorf("ListComments = %+v, %v; want none", got, err)
		}
	})

	t.Run("lists return every page", func(t *testing.T) {
		const n = 130
		files := make([]SeedFile, n)
		for i := range files {
			files[i] = SeedFile{Path: "f" + strconv.Itoa(i) + ".yaml", Status: "added", Content: "x"}
		}
		prs := []SeedPR{{PRInfo: forge.PRInfo{Number: 7, State: "open", HeadSHA: "head"}, Files: files}}
		for i := range n {
			prs = append(prs, SeedPR{PRInfo: forge.PRInfo{Number: 100 + i, State: "open", HeadSHA: "pr" + strconv.Itoa(i)}, Commits: []string{"shared"}})
		}
		d := setup(t, Seed{PRs: prs})
		for i := range n {
			if _, err := d.CreateComment(ctx, Owner, Repo, 7, "c"+strconv.Itoa(i)); err != nil {
				t.Fatalf("CreateComment %d: %v", i, err)
			}
		}
		comments, err := d.ListComments(ctx, Owner, Repo, 7)
		if err != nil || len(comments) != n {
			t.Errorf("ListComments: %d comments, %v; want %d", len(comments), err, n)
		}
		got, err := d.ListPRFiles(ctx, Owner, Repo, forge.PRInfo{Number: 7, HeadSHA: "head"})
		if err != nil || len(got) != n {
			t.Errorf("ListPRFiles: %d files, %v; want %d", len(got), err, n)
		}
		withCommit, err := d.ListPRsForCommit(ctx, Owner, Repo, "shared")
		if err != nil || len(withCommit) != n {
			t.Errorf("ListPRsForCommit: %d PRs, %v; want %d", len(withCommit), err, n)
		}
	})
	t.Run("PRs are found by their commits and carry their labels", func(t *testing.T) {
		pr := forge.PRInfo{Number: 7, State: "open", HeadSHA: "head7", BaseSHA: "base7", Labels: []string{"keep"}}
		merged := forge.PRInfo{Number: 8, State: "closed", Merged: true, HeadSHA: "head8", BaseSHA: "base8"}
		d := setup(t, Seed{PRs: []SeedPR{
			{PRInfo: pr, Commits: []string{"c1", "head7"}},
			{PRInfo: merged, Commits: []string{"head8"}},
		}})
		for _, sha := range []string{"c1", "head7"} {
			got, err := d.ListPRsForCommit(ctx, Owner, Repo, sha)
			if err != nil || len(got) != 1 || !equalPR(got[0], pr) {
				t.Errorf("ListPRsForCommit(%s) = %+v, %v; want [%+v]", sha, got, err, pr)
			}
		}
		if got, err := d.ListPRsForCommit(ctx, Owner, Repo, "head8"); err != nil || len(got) != 1 || !equalPR(got[0], merged) {
			t.Errorf("ListPRsForCommit(head8) = %+v, %v; want [%+v]", got, err, merged)
		}
		if got, err := d.ListPRsForCommit(ctx, Owner, Repo, "elsewhere"); err != nil || len(got) != 0 {
			t.Errorf("ListPRsForCommit(elsewhere) = %+v, %v; want none", got, err)
		}
		if head, err := d.PRHead(ctx, Owner, Repo, 7); err != nil || head != "head7" {
			t.Errorf("PRHead = %q, %v; want head7", head, err)
		}
	})

	t.Run("labels are added once and a missing one is not found", func(t *testing.T) {
		d := setup(t, Seed{PRs: []SeedPR{{PRInfo: forge.PRInfo{Number: 7, State: "open", HeadSHA: "head", Labels: []string{"keep"}}, Commits: []string{"head"}}}})
		labels := func() []string {
			t.Helper()
			prs, err := d.ListPRsForCommit(ctx, Owner, Repo, "head")
			if err != nil || len(prs) != 1 {
				t.Fatalf("ListPRsForCommit = %+v, %v", prs, err)
			}
			return sortedStrings(prs[0].Labels)
		}
		if err := d.AddLabels(ctx, Owner, Repo, 7, []string{"flux/ok", "keep"}); err != nil {
			t.Fatalf("AddLabels: %v", err)
		}
		if err := d.AddLabels(ctx, Owner, Repo, 7, []string{"flux/ok"}); err != nil {
			t.Fatalf("AddLabels again: %v", err)
		}
		if got, want := labels(), []string{"flux/ok", "keep"}; !slices.Equal(got, want) {
			t.Errorf("labels = %v; want %v", got, want)
		}
		if err := d.RemoveLabel(ctx, Owner, Repo, 7, "flux/ok"); err != nil {
			t.Errorf("RemoveLabel: %v", err)
		}
		if err := d.RemoveLabel(ctx, Owner, Repo, 7, "flux/ok"); !errors.Is(err, forge.ErrNotFound) {
			t.Errorf("RemoveLabel(missing) = %v; want ErrNotFound", err)
		}
		if got, want := labels(), []string{"keep"}; !slices.Equal(got, want) {
			t.Errorf("labels = %v; want %v", got, want)
		}
	})
	t.Run("the commit graph", func(t *testing.T) {
		// main: root ← m1 ← merge(m1, f2); feature: m1 ← f1 ← f2; other: root ← o1.
		d := setup(t, Seed{
			DefaultBranch: "main",
			Branches:      map[string]string{"main": "merge", "feature": "f2", "other": "o1"},
			Parents: map[string][]string{
				"m1":    {"root"},
				"f1":    {"m1"},
				"f2":    {"f1"},
				"merge": {"m1", "f2"},
				"o1":    {"root"},
			},
		})
		if got, err := d.CommitParents(ctx, Owner, Repo, "merge"); err != nil || !slices.Equal(got, []string{"m1", "f2"}) {
			t.Errorf("CommitParents(merge) = %v, %v; want [m1 f2]", got, err)
		}
		if got, err := d.CommitParents(ctx, Owner, Repo, "f1"); err != nil || !slices.Equal(got, []string{"m1"}) {
			t.Errorf("CommitParents(f1) = %v, %v; want [m1]", got, err)
		}
		if got, err := d.DefaultBranch(ctx, Owner, Repo); err != nil || got != "main" {
			t.Errorf("DefaultBranch = %q, %v; want main", got, err)
		}
		if got, err := d.MergeBase(ctx, Owner, Repo, "other", "f2"); err != nil || got != "root" {
			t.Errorf("MergeBase(other, f2) = %q, %v; want root", got, err)
		}
		if got, err := d.MergeBase(ctx, Owner, Repo, "main", "f1"); err != nil || got != "f1" {
			t.Errorf("MergeBase(main, f1) = %q, %v; want f1", got, err)
		}
		// Walking back from merge reaches m1 before f1, but f1 is the merge
		// base: m1 is an ancestor of it.
		if got, err := d.MergeBase(ctx, Owner, Repo, "f1", "main"); err != nil || got != "f1" {
			t.Errorf("MergeBase(f1, main) = %q, %v; want f1", got, err)
		}
		for _, tc := range []struct {
			ancestor, descendant string
			want                 bool
		}{
			{"f1", "merge", true},
			{"m1", "f2", true},
			{"f2", "f2", true},
			{"merge", "f2", false},
			{"o1", "merge", false},
		} {
			if got, err := d.IsAncestor(ctx, Owner, Repo, tc.ancestor, tc.descendant); err != nil || got != tc.want {
				t.Errorf("IsAncestor(%s, %s) = %v, %v; want %v", tc.ancestor, tc.descendant, got, err, tc.want)
			}
		}
	})
	t.Run("PR files resolve to their content", func(t *testing.T) {
		want := []SeedFile{
			{Path: "apps/new.yaml", Status: "added", Content: "kind: New"},
			{Path: "apps/edit.yaml", Status: "modified", Content: "kind: Edited"},
			{Path: "apps/gone.yaml", Status: "removed", Content: "kind: Gone"},
			{Path: "apps/moved.yaml", PreviousPath: "apps/old.yaml", Status: "renamed", Content: "kind: Moved"},
		}
		pr := forge.PRInfo{Number: 7, State: "open", HeadSHA: "head", BaseSHA: "base"}
		d := setup(t, Seed{PRs: []SeedPR{{PRInfo: pr, Commits: []string{"head"}, Files: want}}})
		files, err := d.ListPRFiles(ctx, Owner, Repo, pr)
		if err != nil {
			t.Fatalf("ListPRFiles: %v", err)
		}
		got := make([]SeedFile, 0, len(files))
		for _, file := range files {
			content, err := d.FileContent(ctx, Owner, Repo, file.ContentRef)
			if err != nil {
				t.Errorf("FileContent(%s) = %v", file.Path, err)
			}
			got = append(got, SeedFile{Path: file.Path, PreviousPath: file.PreviousPath, Status: file.Status, Content: string(content)})
		}
		slices.SortFunc(got, func(a, b SeedFile) int { return cmp.Compare(a.Path, b.Path) })
		slices.SortFunc(want, func(a, b SeedFile) int { return cmp.Compare(a.Path, b.Path) })
		if !slices.Equal(got, want) {
			t.Errorf("files = %+v; want %+v", got, want)
		}
	})

	t.Run("files at a commit", func(t *testing.T) {
		d := setup(t, Seed{Trees: map[string]map[string]string{
			"base": {"apps/app.yaml": "kind: App", "apps/sub/x.yaml": "kind: X"},
		}})
		if got, found, err := d.FileAtRef(ctx, Owner, Repo, "apps/app.yaml", "base"); err != nil || !found || string(got) != "kind: App" {
			t.Errorf("FileAtRef(file) = %q, %v, %v; want the file", got, found, err)
		}
		for _, path := range []string{"apps/missing.yaml", "apps/sub"} {
			if got, found, err := d.FileAtRef(ctx, Owner, Repo, path, "base"); err != nil || found || got != nil {
				t.Errorf("FileAtRef(%s) = %q, %v, %v; want not found, no error", path, got, found, err)
			}
		}
	})
}

func equalPR(a, b forge.PRInfo) bool {
	return a.Number == b.Number && a.State == b.State && a.Merged == b.Merged &&
		a.HeadSHA == b.HeadSHA && a.BaseSHA == b.BaseSHA &&
		slices.Equal(sortedStrings(a.Labels), sortedStrings(b.Labels))
}

func sortedStrings(in []string) []string {
	out := slices.Clone(in)
	slices.Sort(out)
	return out
}

func sortedComments(in []forge.Comment) []forge.Comment {
	out := slices.Clone(in)
	slices.SortFunc(out, func(a, b forge.Comment) int { return cmp.Compare(a.ID, b.ID) })
	return out
}
