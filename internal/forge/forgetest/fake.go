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

package forgetest

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"

	"github.com/staffbase/flux-ai-bridge/internal/forge"
)

// DefaultLogin is the identity a FakeDriver reports unless Login is set.
const DefaultLogin = "flux-ai-bridge[bot]"

// Call is one driver call a FakeDriver received. Only the fields the method
// takes are set.
type Call struct {
	Method string
	PR     int
	ID     int64
	// Ref is the commit, branch, content ref or merge-base side the call
	// names; Head the head or descendant.
	Ref    string
	Head   string
	Path   string
	Body   string
	Labels []string
}

// FakeDriver is an in-memory forge.Driver for one repository: it ignores
// owner and repo. A PR comes into being when a call or setter first names
// it. Unknown commits have no parents and no PRs.
//
// Hook, when set, runs first in every call, without the fake's lock held,
// so it may block (to park a call) or change the fake. A non-nil error fails
// the call with that error, without changing anything. Every call is logged
// (see Log and Calls), whether it fails or not.
type FakeDriver struct {
	mu   sync.Mutex
	hook func(ctx context.Context, c Call) error
	log  []Call

	login         string
	defaultBranch string
	branches      map[string]string
	parents       map[string][]string
	trees         map[string]map[string]string
	prs           map[int]*fakePR
	comments      map[int64]fakeComment
	nextID        int64
	contents      map[string]string
}

type fakePR struct {
	info    forge.PRInfo
	commits []string
	files   []forge.PRFile
}

type fakeComment struct {
	pr     int
	body   string
	author string
}

var _ forge.Driver = (*FakeDriver)(nil)

// NewFakeDriver returns a FakeDriver holding seed.
func NewFakeDriver(seed Seed) *FakeDriver {
	f := &FakeDriver{
		login:         DefaultLogin,
		defaultBranch: seed.DefaultBranch,
		branches:      maps.Clone(seed.Branches),
		parents:       map[string][]string{},
		trees:         map[string]map[string]string{},
		prs:           map[int]*fakePR{},
		comments:      map[int64]fakeComment{},
		nextID:        1,
		contents:      map[string]string{},
	}
	if f.branches == nil {
		f.branches = map[string]string{}
	}
	for sha, parents := range seed.Parents {
		f.parents[sha] = slices.Clone(parents)
	}
	for ref, tree := range seed.Trees {
		f.trees[ref] = maps.Clone(tree)
	}
	for _, p := range seed.PRs {
		f.AddPR(p)
	}
	return f
}

// SetHook replaces the hook every call runs first (nil removes it).
func (f *FakeDriver) SetHook(hook func(ctx context.Context, c Call) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hook = hook
}

// SetLogin sets the identity the fake reports and authors its comments as.
func (f *FakeDriver) SetLogin(login string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.login = login
}

// AddPR adds a PR, or replaces the one with its number (keeping its
// comments).
func (f *FakeDriver) AddPR(p SeedPR) {
	f.mu.Lock()
	defer f.mu.Unlock()
	pr := &fakePR{info: p.PRInfo, commits: slices.Clone(p.Commits)}
	pr.info.Labels = slices.Clone(p.Labels)
	for _, file := range p.Files {
		ref := "content-" + strconv.Itoa(len(f.contents)+1)
		f.contents[ref] = file.Content
		pr.files = append(pr.files, forge.PRFile{Path: file.Path, ContentRef: ref, Status: file.Status, PreviousPath: file.PreviousPath})
	}
	f.prs[p.Number] = pr
}

// AddComment puts a comment on a PR as author ("" for a human) and returns
// its ID. Unlike CreateComment it is not logged and runs no hook.
func (f *FakeDriver) AddComment(prNumber int, author, body string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pr(prNumber)
	return f.addComment(prNumber, author, body)
}

// DropComment removes a comment, as if someone deleted it on the forge.
func (f *FakeDriver) DropComment(id int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.comments, id)
}

// Comments returns the PR's comments, oldest first.
func (f *FakeDriver) Comments(prNumber int) []forge.Comment {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.listComments(prNumber)
}

// Labels returns the PR's labels, in the order they were added.
func (f *FakeDriver) Labels(prNumber int) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.pr(prNumber).info.Labels)
}

// SetLabels replaces the PR's labels, as if someone edited them on the
// forge.
func (f *FakeDriver) SetLabels(prNumber int, names ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pr(prNumber).info.Labels = slices.Clone(names)
}

// SetPRHead moves the PR's head, as a push to its branch would.
func (f *FakeDriver) SetPRHead(prNumber int, sha string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pr(prNumber).info.HeadSHA = sha
}

// SetParents sets a commit's parents, in order.
func (f *FakeDriver) SetParents(sha string, parents ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.parents[sha] = slices.Clone(parents)
}

// SetBranch points a branch at a commit.
func (f *FakeDriver) SetBranch(name, sha string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.branches[name] = sha
}

// SetDefaultBranch sets the branch DefaultBranch reports.
func (f *FakeDriver) SetDefaultBranch(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.defaultBranch = name
}

// SetFileAtRef puts a file into the tree at ref.
func (f *FakeDriver) SetFileAtRef(ref, path, content string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.trees[ref] == nil {
		f.trees[ref] = map[string]string{}
	}
	f.trees[ref][path] = content
}

// Log returns every call so far, in order.
func (f *FakeDriver) Log() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.log)
}

// Calls counts the calls to method so far.
func (f *FakeDriver) Calls(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.log {
		if c.Method == method {
			n++
		}
	}
	return n
}

// enter logs c and runs the hook. On success it returns with f.mu held.
func (f *FakeDriver) enter(ctx context.Context, c Call) error {
	f.mu.Lock()
	f.log = append(f.log, c)
	hook := f.hook
	f.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, c); err != nil {
			return err
		}
	}
	f.mu.Lock()
	return nil
}

func (f *FakeDriver) pr(n int) *fakePR {
	pr, ok := f.prs[n]
	if !ok {
		pr = &fakePR{info: forge.PRInfo{Number: n, State: "open"}}
		f.prs[n] = pr
	}
	return pr
}

func (f *FakeDriver) addComment(prNumber int, author, body string) int64 {
	id := f.nextID
	f.nextID++
	f.comments[id] = fakeComment{pr: prNumber, body: body, author: author}
	return id
}

func (f *FakeDriver) listComments(prNumber int) []forge.Comment {
	var out []forge.Comment
	for id, c := range f.comments {
		if c.pr == prNumber {
			out = append(out, forge.Comment{ID: id, Body: c.body, Author: c.author})
		}
	}
	slices.SortFunc(out, func(a, b forge.Comment) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// resolve maps a branch name to its tip; anything else is a commit.
func (f *FakeDriver) resolve(ref string) string {
	if sha, ok := f.branches[ref]; ok {
		return sha
	}
	return ref
}

// history returns sha and its ancestors, nearest first (breadth-first).
func (f *FakeDriver) history(sha string) []string {
	seen := map[string]bool{sha: true}
	out := []string{sha}
	for i := 0; i < len(out); i++ {
		for _, p := range f.parents[out[i]] {
			if !seen[p] {
				seen[p] = true
				out = append(out, p)
			}
		}
	}
	return out
}

func notFound(format string, args ...any) error {
	return forge.NotFound(fmt.Errorf(format, args...))
}

func (f *FakeDriver) Identity(ctx context.Context) (string, error) {
	if err := f.enter(ctx, Call{Method: "Identity"}); err != nil {
		return "", err
	}
	defer f.mu.Unlock()
	return f.login, nil
}

func (f *FakeDriver) ListPRsForCommit(ctx context.Context, _, _, sha string) ([]forge.PRInfo, error) {
	if err := f.enter(ctx, Call{Method: "ListPRsForCommit", Ref: sha}); err != nil {
		return nil, err
	}
	defer f.mu.Unlock()
	var out []forge.PRInfo
	for _, n := range slices.Sorted(maps.Keys(f.prs)) {
		if pr := f.prs[n]; slices.Contains(pr.commits, sha) {
			info := pr.info
			info.Labels = slices.Clone(pr.info.Labels)
			out = append(out, info)
		}
	}
	return out, nil
}

func (f *FakeDriver) CommitParents(ctx context.Context, _, _, sha string) ([]string, error) {
	if err := f.enter(ctx, Call{Method: "CommitParents", Ref: sha}); err != nil {
		return nil, err
	}
	defer f.mu.Unlock()
	return slices.Clone(f.parents[f.resolve(sha)]), nil
}

func (f *FakeDriver) DefaultBranch(ctx context.Context, _, _ string) (string, error) {
	if err := f.enter(ctx, Call{Method: "DefaultBranch"}); err != nil {
		return "", err
	}
	defer f.mu.Unlock()
	return f.defaultBranch, nil
}

func (f *FakeDriver) MergeBase(ctx context.Context, _, _, base, head string) (string, error) {
	if err := f.enter(ctx, Call{Method: "MergeBase", Ref: base, Head: head}); err != nil {
		return "", err
	}
	defer f.mu.Unlock()
	inBase := map[string]bool{}
	for _, sha := range f.history(f.resolve(base)) {
		inBase[sha] = true
	}
	var common []string
	for _, sha := range f.history(f.resolve(head)) {
		if inBase[sha] {
			common = append(common, sha)
		}
	}
	// The merge base is a common ancestor that no other common ancestor
	// descends from. Walk order alone doesn't find it: a shorter path can
	// reach an older one first.
	for _, c := range common {
		best := true
		for _, d := range common {
			if d != c && slices.Contains(f.history(d), c) {
				best = false
				break
			}
		}
		if best {
			return c, nil
		}
	}
	return "", nil
}

func (f *FakeDriver) IsAncestor(ctx context.Context, _, _, ancestor, descendant string) (bool, error) {
	if err := f.enter(ctx, Call{Method: "IsAncestor", Ref: ancestor, Head: descendant}); err != nil {
		return false, err
	}
	defer f.mu.Unlock()
	return slices.Contains(f.history(f.resolve(descendant)), f.resolve(ancestor)), nil
}

func (f *FakeDriver) PRHead(ctx context.Context, _, _ string, prNumber int) (string, error) {
	if err := f.enter(ctx, Call{Method: "PRHead", PR: prNumber}); err != nil {
		return "", err
	}
	defer f.mu.Unlock()
	return f.pr(prNumber).info.HeadSHA, nil
}

func (f *FakeDriver) ListComments(ctx context.Context, _, _ string, prNumber int) ([]forge.Comment, error) {
	if err := f.enter(ctx, Call{Method: "ListComments", PR: prNumber}); err != nil {
		return nil, err
	}
	defer f.mu.Unlock()
	return f.listComments(prNumber), nil
}

func (f *FakeDriver) GetComment(ctx context.Context, _, _ string, id int64) error {
	if err := f.enter(ctx, Call{Method: "GetComment", ID: id}); err != nil {
		return err
	}
	defer f.mu.Unlock()
	if _, ok := f.comments[id]; !ok {
		return notFound("comment %d not found", id)
	}
	return nil
}

func (f *FakeDriver) CreateComment(ctx context.Context, _, _ string, prNumber int, body string) (int64, error) {
	if err := f.enter(ctx, Call{Method: "CreateComment", PR: prNumber, Body: body}); err != nil {
		return 0, err
	}
	defer f.mu.Unlock()
	f.pr(prNumber)
	return f.addComment(prNumber, f.login, body), nil
}

func (f *FakeDriver) DeleteComment(ctx context.Context, _, _ string, id int64) error {
	if err := f.enter(ctx, Call{Method: "DeleteComment", ID: id}); err != nil {
		return err
	}
	defer f.mu.Unlock()
	if _, ok := f.comments[id]; !ok {
		return notFound("comment %d not found", id)
	}
	delete(f.comments, id)
	return nil
}

func (f *FakeDriver) AddLabels(ctx context.Context, _, _ string, prNumber int, names []string) error {
	if err := f.enter(ctx, Call{Method: "AddLabels", PR: prNumber, Labels: slices.Clone(names)}); err != nil {
		return err
	}
	defer f.mu.Unlock()
	pr := f.pr(prNumber)
	for _, name := range names {
		if !slices.Contains(pr.info.Labels, name) {
			pr.info.Labels = append(pr.info.Labels, name)
		}
	}
	return nil
}

func (f *FakeDriver) RemoveLabel(ctx context.Context, _, _ string, prNumber int, name string) error {
	if err := f.enter(ctx, Call{Method: "RemoveLabel", PR: prNumber, Labels: []string{name}}); err != nil {
		return err
	}
	defer f.mu.Unlock()
	pr := f.pr(prNumber)
	i := slices.Index(pr.info.Labels, name)
	if i < 0 {
		return notFound("label %q not on PR %d", name, prNumber)
	}
	pr.info.Labels = slices.Delete(pr.info.Labels, i, i+1)
	return nil
}

func (f *FakeDriver) ListPRFiles(ctx context.Context, _, _ string, pr forge.PRInfo) ([]forge.PRFile, error) {
	if err := f.enter(ctx, Call{Method: "ListPRFiles", PR: pr.Number, Ref: pr.HeadSHA}); err != nil {
		return nil, err
	}
	defer f.mu.Unlock()
	return slices.Clone(f.pr(pr.Number).files), nil
}

func (f *FakeDriver) FileContent(ctx context.Context, _, _, ref string) ([]byte, error) {
	if err := f.enter(ctx, Call{Method: "FileContent", Ref: ref}); err != nil {
		return nil, err
	}
	defer f.mu.Unlock()
	content, ok := f.contents[ref]
	if !ok {
		return nil, notFound("content %s not found", ref)
	}
	return []byte(content), nil
}

func (f *FakeDriver) FileAtRef(ctx context.Context, _, _, path, ref string) ([]byte, bool, error) {
	if err := f.enter(ctx, Call{Method: "FileAtRef", Ref: ref, Path: path}); err != nil {
		return nil, false, err
	}
	defer f.mu.Unlock()
	content, ok := f.trees[f.resolve(ref)][path]
	if !ok {
		return nil, false, nil // absent, or a directory
	}
	return []byte(content), true, nil
}
