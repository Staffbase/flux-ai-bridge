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

// Package github is the forge.Driver for GitHub and GitHub Enterprise. It
// authenticates as a GitHub App only: bridge installs get bounded
// permissions, no per-user PAT rotation, and bot-style comment attribution.
package github

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/bradleyfalzon/ghinstallation/v2"
	gh "github.com/google/go-github/v62/github"
	"github.com/staffbase/flux-ai-bridge/internal/forge"
	"github.com/staffbase/flux-ai-bridge/internal/forge/httputil"
	"github.com/staffbase/flux-ai-bridge/internal/metrics"
)

const requestTimeout = 30 * time.Second

// AuthConfig collects the GitHub App credentials. Exactly one of
// AppPrivateKeyPEM or AppPrivateKeyFile must be set; the other two ID
// fields are always required.
type AuthConfig struct {
	AppID             int64  // GitHub App ID (numeric)
	AppPrivateKeyFile string // Path to the App's PEM private key
	AppPrivateKeyPEM  string // PEM contents inlined directly
	BaseURL           string // GitHub Enterprise / mock — empty = api.github.com
	InstallationID    int64  // Installation ID for the target org/user
}

// AuthFromEnv reads the standard GitHub App env vars used by main.go.
// Returns a config the caller hands to New. githubAPIURL routes requests at
// GitHub Enterprise / mock-github when non-empty.
func AuthFromEnv(githubAPIURL string) (AuthConfig, error) {
	cfg := AuthConfig{BaseURL: githubAPIURL}
	if v := os.Getenv("GITHUB_APP_ID"); v != "" {
		id, err := parseInt64(v)
		if err != nil {
			return cfg, fmt.Errorf("GITHUB_APP_ID: %w", err)
		}
		cfg.AppID = id
	}
	if v := os.Getenv("GITHUB_APP_INSTALLATION_ID"); v != "" {
		id, err := parseInt64(v)
		if err != nil {
			return cfg, fmt.Errorf("GITHUB_APP_INSTALLATION_ID: %w", err)
		}
		cfg.InstallationID = id
	}
	cfg.AppPrivateKeyPEM = os.Getenv("GITHUB_APP_PRIVATE_KEY")
	cfg.AppPrivateKeyFile = os.Getenv("GITHUB_APP_PRIVATE_KEY_FILE")
	return cfg, nil
}

func parseInt64(s string) (int64, error) {
	return strconv.ParseInt(strings.TrimSpace(s), 10, 64)
}

// validate ensures all required App fields are present.
func (c AuthConfig) validate() error {
	if c.AppID == 0 || c.InstallationID == 0 || (c.AppPrivateKeyPEM == "" && c.AppPrivateKeyFile == "") {
		return fmt.Errorf("GitHub App config incomplete: need GITHUB_APP_ID + GITHUB_APP_INSTALLATION_ID + GITHUB_APP_PRIVATE_KEY (or _FILE)")
	}
	return nil
}

// Driver implements forge.Driver against the GitHub REST API.
type Driver struct {
	client *gh.Client
	// appClient authenticates with the App JWT instead of the installation
	// token. It serves the App-level endpoints (GET /app) only.
	appClient *gh.Client
}

var _ forge.Driver = (*Driver)(nil)

// New constructs a Driver using GitHub App auth. The PEM is parsed eagerly
// by ghinstallation, so misconfigured keys fail at startup rather than at
// first API call.
func New(cfg AuthConfig) (*Driver, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	tr, appTr, err := newAppTransport(cfg)
	if err != nil {
		return nil, fmt.Errorf("github app transport: %w", err)
	}
	httpClient := &http.Client{Transport: tr, Timeout: requestTimeout, CheckRedirect: httputil.SameOriginRedirect}
	ghClient := gh.NewClient(httpClient)
	appClient := gh.NewClient(&http.Client{Transport: appTr, Timeout: requestTimeout, CheckRedirect: httputil.SameOriginRedirect})
	if cfg.BaseURL != "" {
		var err error
		ghClient, err = ghClient.WithEnterpriseURLs(cfg.BaseURL, cfg.BaseURL)
		if err != nil {
			return nil, fmt.Errorf("github client with enterprise urls: %w", err)
		}
		appClient, err = appClient.WithEnterpriseURLs(cfg.BaseURL, cfg.BaseURL)
		if err != nil {
			return nil, fmt.Errorf("github app client with enterprise urls: %w", err)
		}
		// ghinstallation's installation-token refresh goes to api.github.com
		// by default. Point it at the SAME normalized REST root go-github
		// uses (WithEnterpriseURLs appends /api/v3/ for a bare GHE host) —
		// real GHE serves /app/installations/{id}/access_tokens under
		// /api/v3 too, so a raw host here would 404 token issuance while
		// REST calls succeed.
		tr.BaseURL = strings.TrimSuffix(ghClient.BaseURL.String(), "/")
	}
	return &Driver{client: ghClient, appClient: appClient}, nil
}

// newAppTransport returns the installation-token transport the driver's API
// calls use, and the App JWT transport it is built on (for the App-level
// endpoints, such as GET /app). The request counter sits at the BASE of the
// ghinstallation transport, so it also counts the installation-token
// refreshes ghinstallation issues internally.
func newAppTransport(cfg AuthConfig) (*ghinstallation.Transport, *ghinstallation.AppsTransport, error) {
	var (
		appTr *ghinstallation.AppsTransport
		err   error
	)
	base := &httputil.CountingTransport{Base: http.DefaultTransport, Requests: metrics.GitHubAPIRequests}
	if cfg.AppPrivateKeyFile != "" {
		appTr, err = ghinstallation.NewAppsTransportKeyFromFile(base, cfg.AppID, cfg.AppPrivateKeyFile)
	} else {
		appTr, err = ghinstallation.NewAppsTransport(base, cfg.AppID, []byte(cfg.AppPrivateKeyPEM))
	}
	if err != nil {
		return nil, nil, err
	}
	return ghinstallation.NewFromAppsTransport(appTr, cfg.InstallationID), appTr, nil
}

// Identity looks up the App the bridge authenticates as (GET /app, with the
// App JWT — no extra permission needed) and returns the login its comments
// are authored by, `<slug>[bot]`.
func (d *Driver) Identity(ctx context.Context) (string, error) {
	app, resp, err := d.appClient.Apps.Get(ctx, "")
	if err := check(resp, err); err != nil {
		return "", fmt.Errorf("get app: %w", err)
	}
	slug := app.GetSlug()
	if slug == "" {
		return "", errors.New("get app: response has no slug")
	}
	return slug + "[bot]", nil
}

// ListPRsForCommit lists GET /commits/{sha}/pulls, every page: a single
// commit can be the head of arbitrarily many PRs (cherry-pick targets,
// dependabot batches, autodev fanouts), and the default page size is 30.
func (d *Driver) ListPRsForCommit(ctx context.Context, owner, repo, sha string) ([]forge.PRInfo, error) {
	prs, err := collect(func(opt gh.ListOptions) ([]*gh.PullRequest, *gh.Response, error) {
		return d.client.PullRequests.ListPullRequestsWithCommit(ctx, owner, repo, sha, &opt)
	})
	if err != nil {
		return nil, err
	}
	out := make([]forge.PRInfo, 0, len(prs))
	for _, pr := range prs {
		labels := make([]string, 0, len(pr.Labels))
		for _, l := range pr.Labels {
			if name := l.GetName(); name != "" {
				labels = append(labels, name)
			}
		}
		out = append(out, forge.PRInfo{
			Labels: labels,
			// List-form PR objects (GET /commits/{sha}/pulls) carry
			// merged_at but never the `merged` boolean, so GetMerged()
			// would be false even for merged PRs. Derive it.
			Merged:  pr.MergedAt != nil,
			Number:  pr.GetNumber(),
			State:   pr.GetState(),
			HeadSHA: pr.GetHead().GetSHA(),
			BaseSHA: pr.GetBase().GetSHA(),
		})
	}
	return out, nil
}

// CommitParents reads GET /commits/{sha}.
func (d *Driver) CommitParents(ctx context.Context, owner, repo, sha string) ([]string, error) {
	commit, resp, err := d.client.Repositories.GetCommit(ctx, owner, repo, sha, nil)
	if err := check(resp, err); err != nil {
		return nil, err
	}
	parents := make([]string, 0, len(commit.Parents))
	for _, p := range commit.Parents {
		parents = append(parents, p.GetSHA())
	}
	return parents, nil
}

func (d *Driver) DefaultBranch(ctx context.Context, owner, repo string) (string, error) {
	r, resp, err := d.client.Repositories.Get(ctx, owner, repo)
	if err := check(resp, err); err != nil {
		return "", err
	}
	return r.GetDefaultBranch(), nil
}

// MergeBase reads merge_base_commit from a compare of base...head. One
// commit per page keeps the response small; the merge base is present
// regardless.
func (d *Driver) MergeBase(ctx context.Context, owner, repo, base, head string) (string, error) {
	cmpRes, resp, err := d.client.Repositories.CompareCommits(ctx, owner, repo, base, head, &gh.ListOptions{PerPage: 1})
	if err := check(resp, err); err != nil {
		return "", err
	}
	return cmpRes.GetMergeBaseCommit().GetSHA(), nil
}

// IsAncestor compares ancestor...descendant. "ahead": descendant has
// ancestor plus more commits; "identical": the same commit. "behind" and
// "diverged" mean ancestor has commits descendant lacks.
func (d *Driver) IsAncestor(ctx context.Context, owner, repo, ancestor, descendant string) (bool, error) {
	// One commit per page keeps the response small; status is present
	// regardless.
	cmpRes, resp, err := d.client.Repositories.CompareCommits(ctx, owner, repo, ancestor, descendant, &gh.ListOptions{PerPage: 1})
	if err := check(resp, err); err != nil {
		return false, err
	}
	return cmpRes.GetStatus() == "ahead" || cmpRes.GetStatus() == "identical", nil
}

func (d *Driver) PRHead(ctx context.Context, owner, repo string, prNumber int) (string, error) {
	pr, resp, err := d.client.PullRequests.Get(ctx, owner, repo, prNumber)
	if err := check(resp, err); err != nil {
		return "", err
	}
	return pr.GetHead().GetSHA(), nil
}

func (d *Driver) ListComments(ctx context.Context, owner, repo string, prNumber int) ([]forge.Comment, error) {
	comments, err := collect(func(opt gh.ListOptions) ([]*gh.IssueComment, *gh.Response, error) {
		return d.client.Issues.ListComments(ctx, owner, repo, prNumber, &gh.IssueListCommentsOptions{ListOptions: opt})
	})
	if err != nil {
		return nil, err
	}
	out := make([]forge.Comment, 0, len(comments))
	for _, cm := range comments {
		out = append(out, toComment(cm))
	}
	return out, nil
}

// toComment converts a GitHub comment. A comment by a human account (type
// "User") gets no Author: GitHub Apps post as type "Bot", so such a comment
// is never the bridge's, whatever its login.
func toComment(cm *gh.IssueComment) forge.Comment {
	out := forge.Comment{ID: cm.GetID(), Body: cm.GetBody()}
	if cm.GetUser().GetType() != "User" {
		out.Author = cm.GetUser().GetLogin()
	}
	return out
}

func (d *Driver) GetComment(ctx context.Context, owner, repo string, id int64) error {
	_, resp, err := d.client.Issues.GetComment(ctx, owner, repo, id)
	return check(resp, err)
}

func (d *Driver) CreateComment(ctx context.Context, owner, repo string, prNumber int, body string) (int64, error) {
	cm, resp, err := d.client.Issues.CreateComment(ctx, owner, repo, prNumber, &gh.IssueComment{Body: gh.String(body)})
	if err := check(resp, err); err != nil {
		return 0, err
	}
	return cm.GetID(), nil
}

func (d *Driver) DeleteComment(ctx context.Context, owner, repo string, id int64) error {
	resp, err := d.client.Issues.DeleteComment(ctx, owner, repo, id)
	return check(resp, err)
}

// AddLabels uses POST /issues/{n}/labels, which is server-side idempotent
// (existing labels are not duplicated) and auto-creates labels that don't
// exist on the repo.
func (d *Driver) AddLabels(ctx context.Context, owner, repo string, prNumber int, names []string) error {
	_, resp, err := d.client.Issues.AddLabelsToIssue(ctx, owner, repo, prNumber, names)
	return check(resp, err)
}

func (d *Driver) RemoveLabel(ctx context.Context, owner, repo string, prNumber int, name string) error {
	// go-github puts the label into the URL path verbatim, so `status/failed`
	// would hit `.../labels/status/failed` and `a#b` `.../labels/a` — both
	// 404, read as "not on the PR", leaving the stale label in place.
	resp, err := d.client.Issues.RemoveLabelForIssue(ctx, owner, repo, prNumber, url.PathEscape(name))
	return check(resp, err)
}

// ListPRFiles lists GET /pulls/{n}/files, every page (the per-page max is
// 100; the API hard-caps at 3000 files per PR). ContentRef is the file's
// blob SHA: at the PR's head, or for a removed file the deleted blob.
func (d *Driver) ListPRFiles(ctx context.Context, owner, repo string, pr forge.PRInfo) ([]forge.PRFile, error) {
	files, err := collect(func(opt gh.ListOptions) ([]*gh.CommitFile, *gh.Response, error) {
		return d.client.PullRequests.ListFiles(ctx, owner, repo, pr.Number, &opt)
	})
	if err != nil {
		return nil, err
	}
	var out []forge.PRFile
	for _, f := range files {
		if name := f.GetFilename(); name != "" {
			out = append(out, forge.PRFile{
				Path:         name,
				ContentRef:   f.GetSHA(),
				Status:       f.GetStatus(),
				PreviousPath: f.GetPreviousFilename(),
			})
		}
	}
	return out, nil
}

// FileContent fetches the decoded bytes of a git blob by SHA. go-github
// returns the API's encoded content as-is, so a "base64" blob is decoded
// here.
func (d *Driver) FileContent(ctx context.Context, owner, repo, sha string) ([]byte, error) {
	blob, resp, err := d.client.Git.GetBlob(ctx, owner, repo, sha)
	if err := check(resp, err); err != nil {
		return nil, fmt.Errorf("get blob %s: %w", sha, err)
	}
	if blob == nil {
		return nil, nil
	}
	content := blob.GetContent()
	if blob.GetEncoding() == "base64" {
		decoded, derr := base64.StdEncoding.DecodeString(content)
		if derr != nil {
			return nil, fmt.Errorf("decode blob %s: %w", sha, derr)
		}
		return decoded, nil
	}
	return []byte(content), nil
}

// FileAtRef fetches a single file's decoded bytes at a git ref. found is
// false (with nil error) when the path doesn't resolve to a file at ref — a
// 404 (absent) or a directory.
func (d *Driver) FileAtRef(ctx context.Context, owner, repo, path, ref string) (content []byte, found bool, err error) {
	fileContent, _, resp, err := d.client.Repositories.GetContents(ctx, owner, repo, path, &gh.RepositoryContentGetOptions{Ref: ref})
	if err := check(resp, err); err != nil {
		if errors.Is(err, forge.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("get contents %s@%s: %w", path, ref, err)
	}
	if fileContent == nil {
		return nil, false, nil // a directory, not a file
	}
	// GetContent decodes base64 per the content's Encoding field.
	decoded, derr := fileContent.GetContent()
	if derr != nil {
		return nil, false, fmt.Errorf("decode contents %s@%s: %w", path, ref, derr)
	}
	return []byte(decoded), true, nil
}

// collect reads every page of a GitHub list call, 100 items a page.
func collect[T any](list func(opt gh.ListOptions) ([]T, *gh.Response, error)) ([]T, error) {
	opt := gh.ListOptions{PerPage: 100}
	var out []T
	for {
		page, resp, err := list(opt)
		if err := check(resp, err); err != nil {
			return nil, err
		}
		out = append(out, page...)
		if resp == nil || resp.NextPage == 0 {
			return out, nil
		}
		opt.Page = resp.NextPage
	}
}

// check runs after every GitHub call. It records the rate-limit metrics and
// maps the error to the forge's: go-github's rate-limit errors become a
// *forge.RateLimitError, a 404 matches forge.ErrNotFound. The messages stay
// go-github's own.
func check(resp *gh.Response, err error) error {
	recordRateLimit(resp, err)
	if err == nil {
		return nil
	}
	var rateLimitErr *gh.RateLimitError
	var abuseLimitErr *gh.AbuseRateLimitError
	switch {
	case errors.As(err, &abuseLimitErr):
		rl := &forge.RateLimitError{Err: err}
		if abuseLimitErr.RetryAfter != nil {
			rl.RetryAfter = *abuseLimitErr.RetryAfter
		}
		return rl
	case errors.As(err, &rateLimitErr):
		return &forge.RateLimitError{Reset: rateLimitErr.Rate.Reset.Time, Err: err}
	case resp != nil && resp.StatusCode == http.StatusNotFound:
		return forge.NotFound(err)
	}
	return err
}

// recordRateLimit pulls the rate-limit headers from a go-github response and
// classifies errors into two buckets so quota alerts don't false-positive on
// auth issues (and vice versa):
//
//   - flux_ai_bridge_github_rate_limit_hits_total — bumped when err is a
//     *github.RateLimitError (primary) or *github.AbuseRateLimitError
//     (secondary / abuse).
//   - flux_ai_bridge_github_auth_failures_total — bumped on any other
//     401/403 (revoked PAT, uninstalled App, etc.). go-github surfaces
//     401/403 as a *github.ErrorResponse — err is non-nil but represents
//     the authoritative auth failure, so we count it.
//
// check calls it after every API call, so the remaining-quota gauge reflects
// the most recent observation, regardless of error.
func recordRateLimit(resp *gh.Response, err error) {
	if resp == nil {
		// Some go-github errors (e.g. transport-level) come back with a nil
		// Response; we still want to classify the error type if possible.
		if err != nil && isRateLimitError(err) {
			metrics.GitHubRateLimitHits.Inc()
		}
		return
	}
	// Only responses that carry rate-limit headers update the gauge; go-github
	// leaves Rate zeroed otherwise (e.g. a 502 from GitHub's edge), and
	// recording that 0 fires a false "quota exhausted" alert.
	if resp.Rate.Limit > 0 {
		metrics.GitHubRateLimitRemaining.Set(float64(resp.Rate.Remaining))
	}
	if err != nil && isRateLimitError(err) {
		metrics.GitHubRateLimitHits.Inc()
		return
	}
	if resp.StatusCode == 401 || resp.StatusCode == 403 {
		metrics.GitHubAuthFailures.Inc()
	}
}

// isRateLimitError matches go-github's two typed rate-limit errors. Both
// are unwrap-safe with errors.As, so wrapped errors still classify
// correctly.
func isRateLimitError(err error) bool {
	var rateLimitErr *gh.RateLimitError
	var abuseLimitErr *gh.AbuseRateLimitError
	return errors.As(err, &rateLimitErr) || errors.As(err, &abuseLimitErr)
}
