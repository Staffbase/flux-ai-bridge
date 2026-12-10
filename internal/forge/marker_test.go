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

import "testing"

func TestIsBridgeComment(t *testing.T) {
	marker := commentMarkerFor("apps", "web")
	const self = "flux-ai-bridge[bot]"
	for name, tc := range map[string]struct {
		comment  Comment
		botLogin string // "" = the App's identity is unknown: no comment matches
		want     bool
	}{
		"bridge comment":                         {Comment{Author: self, Body: marker + "\n# ✅ Flux Status"}, self, true},
		"bridge login in other case":             {Comment{Author: "Flux-AI-Bridge[bot]", Body: marker + "\n"}, self, true},
		"other bot with a copied marker":         {Comment{Author: "other-app[bot]", Body: marker + "\n# ✅ Flux Status"}, self, false},
		"no author info":                         {Comment{Body: marker + "\nbody"}, self, false},
		"human quoting the marker":               {Comment{Author: "someone", Body: marker + "\nplease look"}, self, false},
		"marker further down the body":           {Comment{Author: self, Body: "note\n" + marker + "\n"}, self, false},
		"other scope's marker":                   {Comment{Author: self, Body: commentMarkerFor("apps", "web-canary") + "\n"}, self, false},
		"identity unknown: the bridge's marker":  {Comment{Author: self, Body: marker + "\n"}, "", false},
		"identity unknown: any bot's marker":     {Comment{Author: "other-app[bot]", Body: marker + "\n"}, "", false},
		"identity unknown: no author info":       {Comment{Body: marker + "\nbody"}, "", false},
		"identity unknown: human quoting marker": {Comment{Author: "someone", Body: marker + "\n"}, "", false},
	} {
		if got := isBridgeComment(tc.comment, marker, tc.botLogin); got != tc.want {
			t.Errorf("%s: isBridgeComment = %v, want %v", name, got, tc.want)
		}
	}
}
