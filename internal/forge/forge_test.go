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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/staffbase/flux-ai-bridge/internal/forge"
)

// RateLimitCooldown follows the rate limit's hint (Retry-After, else the
// quota reset) within [1m, 1h], defaults to 10m without one, gives what is
// left of a label cooldown, and is 0 for anything else.
func TestRateLimitCooldown(t *testing.T) {
	base := errors.New("rate limited")
	tests := []struct {
		name     string
		err      error
		min, max time.Duration
	}{
		{"Retry-After", &forge.RateLimitError{RetryAfter: 3 * time.Minute, Err: base}, 3 * time.Minute, 3 * time.Minute},
		{"Retry-After below the floor", &forge.RateLimitError{RetryAfter: 5 * time.Second, Err: base}, time.Minute, time.Minute},
		{"Retry-After wins over reset", &forge.RateLimitError{RetryAfter: 2 * time.Minute, Reset: time.Now().Add(30 * time.Minute), Err: base}, 2 * time.Minute, 2 * time.Minute},
		{"until reset", &forge.RateLimitError{Reset: time.Now().Add(20 * time.Minute), Err: base}, 19 * time.Minute, 20 * time.Minute},
		{"reset beyond the cap", &forge.RateLimitError{Reset: time.Now().Add(3 * time.Hour), Err: base}, time.Hour, time.Hour},
		{"no hint", &forge.RateLimitError{Err: base}, 10 * time.Minute, 10 * time.Minute},
		{"wrapped", fmt.Errorf("post pr comment: %w", &forge.RateLimitError{RetryAfter: 2 * time.Minute, Err: base}), 2 * time.Minute, 2 * time.Minute},
		{"label cooldown", fmt.Errorf("set labels: %w", &forge.PRLabelCooldownError{Remaining: 4 * time.Minute}), 4 * time.Minute, 4 * time.Minute},
		{"not a rate limit", errors.New("boom"), 0, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := forge.RateLimitCooldown(tt.err); got < tt.min || got > tt.max {
				t.Errorf("RateLimitCooldown = %s, want within [%s, %s]", got, tt.min, tt.max)
			}
		})
	}
}

// A label cooldown backs off like a rate limit but is not one: IsRateLimit
// stays false for it.
func TestIsRateLimit(t *testing.T) {
	if !forge.IsRateLimit(fmt.Errorf("x: %w", &forge.RateLimitError{Err: errors.New("limit")})) {
		t.Error("wrapped RateLimitError: IsRateLimit = false")
	}
	if forge.IsRateLimit(&forge.PRLabelCooldownError{Remaining: time.Minute}) {
		t.Error("PRLabelCooldownError: IsRateLimit = true")
	}
	if forge.IsRateLimit(errors.New("boom")) {
		t.Error("plain error: IsRateLimit = true")
	}
}

// NotFound keeps the forge's message and still unwraps to it.
func TestNotFound(t *testing.T) {
	orig := errors.New("404 Not Found")
	err := fmt.Errorf("delete: %w", forge.NotFound(orig))
	if !errors.Is(err, forge.ErrNotFound) || !errors.Is(err, orig) {
		t.Fatalf("errors.Is: ErrNotFound %v, original %v; want both", errors.Is(err, forge.ErrNotFound), errors.Is(err, orig))
	}
	if err.Error() != "delete: 404 Not Found" {
		t.Fatalf("message = %q, want the original one", err.Error())
	}
}
