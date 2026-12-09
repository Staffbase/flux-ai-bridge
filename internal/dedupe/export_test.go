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

package dedupe

import "time"

// HasPR peeks whether a per-PR-head admission mark is present without
// touching it. Test-only: production code admits with MarkPRIfNew.
func (c *Cache) HasPR(ns, name string, pr int, headSHA string) bool {
	if c == nil || c.s == nil {
		return false
	}
	_, hit := c.s.Get(Key{Namespace: ns, Name: name, PR: pr, SHA: headSHA})
	return hit
}

// WriteLabelStateAfterRead writes field to the label-state map key as a write
// whose PTTL read returned left does: the read may be stale, when another
// replica renewed the map since.
func (c *Cache) WriteLabelStateAfterRead(key, field, value string, left, ttl time.Duration) error {
	r := c.s.(*redisStore)
	ctx, cancel := r.ctx()
	defer cancel()
	rk := r.labelKeyOf(key)
	pipe := r.client.Pipeline()
	pipe.HSet(ctx, rk, field, value)
	return r.execExtending(ctx, pipe, rk, left, ttl)
}

// DisableExpireGT makes the store act as on a server that rejected EXPIRE
// NX/GT (Redis before 7.0).
func (c *Cache) DisableExpireGT() { c.s.(*redisStore).noExpireGT.Store(true) }
