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
	"testing"
)

// The shared identity logic (another App's comments, retry on use) is tested
// in internal/forge. These cover how the driver asks GitHub for it.

func appMux(appHandler http.HandlerFunc) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v3/app", appHandler)
	return mux
}

// GET /app is called with the App JWT, not the installation token (the
// endpoint only accepts the JWT), and the login is the slug plus "[bot]".
func TestResolveAppIdentity_UsesTheAppJWT(t *testing.T) {
	var auth string
	c := newCommenter(t, appMux(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 12345, "slug": "flux-ai-bridge", "name": "flux-ai-bridge"})
	}))
	if err := c.ResolveIdentity(context.Background()); err != nil {
		t.Fatalf("ResolveAppIdentity: %v", err)
	}
	if !strings.HasPrefix(auth, "Bearer ") {
		t.Errorf("GET /app Authorization = %q, want the App JWT (Bearer)", auth)
	}
	if got := c.BotLogin(); got != "flux-ai-bridge[bot]" {
		t.Errorf("BotLogin = %q, want flux-ai-bridge[bot]", got)
	}
}

// An App response without a slug can't name the bridge's login: treat it as a
// failed lookup rather than matching "[bot]".
func TestResolveAppIdentity_EmptySlugIsAnError(t *testing.T) {
	c := newCommenter(t, appMux(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 12345})
	}))
	if err := c.ResolveIdentity(context.Background()); err == nil {
		t.Fatal("ResolveAppIdentity: want an error for an App without a slug")
	}
	if got := c.BotLogin(); got != "" {
		t.Errorf("BotLogin = %q, want empty", got)
	}
}
