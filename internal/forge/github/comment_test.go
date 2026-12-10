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

package github

import (
	"testing"

	gh "github.com/google/go-github/v62/github"
)

// Only a bot (GitHub App) author is passed on: a human account's comment gets
// no Author, so it never counts as the bridge's even if the logins matched.
func TestToComment_Author(t *testing.T) {
	for name, tc := range map[string]struct {
		user *gh.User
		want string
	}{
		"bot":            {&gh.User{Type: gh.String("Bot"), Login: gh.String("flux-ai-bridge[bot]")}, "flux-ai-bridge[bot]"},
		"human":          {&gh.User{Type: gh.String("User"), Login: gh.String("flux-ai-bridge[bot]")}, ""},
		"no author info": {nil, ""},
	} {
		got := toComment(&gh.IssueComment{ID: gh.Int64(7), Body: gh.String("b"), User: tc.user})
		if got.Author != tc.want || got.ID != 7 || got.Body != "b" {
			t.Errorf("%s: toComment = %+v, want Author %q, ID 7, Body b", name, got, tc.want)
		}
	}
}
