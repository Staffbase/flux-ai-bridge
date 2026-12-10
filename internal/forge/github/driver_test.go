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
	"errors"
	"testing"

	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/forgetest"
)

// Every call passes GitHub's error on: a 404 as forge.ErrNotFound (except
// FileAtRef, where it means "no such file"), anything else as a plain error.
func TestDriver_PassesErrorsOn(t *testing.T) {
	ctx := context.Background()
	calls := map[string]func(d forge.Driver) error{
		"Identity":         func(d forge.Driver) error { _, err := d.Identity(ctx); return err },
		"ListPRsForCommit": func(d forge.Driver) error { _, err := d.ListPRsForCommit(ctx, "owner", "repo", "sha"); return err },
		"CommitParents":    func(d forge.Driver) error { _, err := d.CommitParents(ctx, "owner", "repo", "sha"); return err },
		"DefaultBranch":    func(d forge.Driver) error { _, err := d.DefaultBranch(ctx, "owner", "repo"); return err },
		"MergeBase":        func(d forge.Driver) error { _, err := d.MergeBase(ctx, "owner", "repo", "main", "sha"); return err },
		"IsAncestor":       func(d forge.Driver) error { _, err := d.IsAncestor(ctx, "owner", "repo", "a", "b"); return err },
		"PRHead":           func(d forge.Driver) error { _, err := d.PRHead(ctx, "owner", "repo", 42); return err },
		"ListComments":     func(d forge.Driver) error { _, err := d.ListComments(ctx, "owner", "repo", 42); return err },
		"GetComment":       func(d forge.Driver) error { return d.GetComment(ctx, "owner", "repo", 1) },
		"CreateComment":    func(d forge.Driver) error { _, err := d.CreateComment(ctx, "owner", "repo", 42, "x"); return err },
		"DeleteComment":    func(d forge.Driver) error { return d.DeleteComment(ctx, "owner", "repo", 1) },
		"AddLabels":        func(d forge.Driver) error { return d.AddLabels(ctx, "owner", "repo", 42, []string{"l"}) },
		"RemoveLabel":      func(d forge.Driver) error { return d.RemoveLabel(ctx, "owner", "repo", 42, "l") },
		"ListPRFiles": func(d forge.Driver) error {
			_, err := d.ListPRFiles(ctx, "owner", "repo", forge.PRInfo{Number: 42})
			return err
		},
		"FileContent": func(d forge.Driver) error { _, err := d.FileContent(ctx, "owner", "repo", "ref"); return err },
		"FileAtRef": func(d forge.Driver) error {
			_, _, err := d.FileAtRef(ctx, "owner", "repo", "a.yaml", "ref")
			return err
		},
	}
	for _, tc := range []struct {
		name         string
		err          error
		wantNotFound bool
	}{
		{"404", forge.NotFound(errors.New("gone")), true},
		{"500", errors.New("boom"), false},
	} {
		fake := forgetest.NewFakeDriver(forgetest.Seed{})
		fake.SetHook(func(context.Context, forgetest.Call) error { return tc.err })
		_, d := newFakeGitHub(t, fake)
		for method, call := range calls {
			err := call(d)
			if method == "FileAtRef" && tc.wantNotFound {
				if err != nil {
					t.Errorf("%s: FileAtRef = %v; want no error for a missing file", tc.name, err)
				}
				continue
			}
			if err == nil {
				t.Errorf("%s: %s returned no error", tc.name, method)
				continue
			}
			if got := errors.Is(err, forge.ErrNotFound); got != tc.wantNotFound {
				t.Errorf("%s: %s = %v; errors.Is(ErrNotFound) = %v, want %v", tc.name, method, err, got, tc.wantNotFound)
			}
		}
	}
}
