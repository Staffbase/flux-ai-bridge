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

// Package httputil holds the HTTP plumbing every forge driver shares.
package httputil

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

// maxRedirects matches net/http's default redirect limit.
const maxRedirects = 10

// SameOriginRedirect refuses a redirect that leaves the origin (scheme, host
// and port) of the original request. Use it as http.Client.CheckRedirect
// when a transport sets the Authorization header itself: net/http drops the
// header on a cross-origin hop, but such a transport (ghinstallation, for
// one) sets it again in RoundTrip for every request, so following the
// redirect would hand the credential to the other origin.
func SameOriginRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= maxRedirects {
		return fmt.Errorf("stopped after %d redirects", maxRedirects)
	}
	orig := via[0].URL
	if req.URL.Scheme != orig.Scheme || req.URL.Host != orig.Host {
		return fmt.Errorf("refusing redirect from %s://%s to another origin %s://%s",
			orig.Scheme, orig.Host, req.URL.Scheme, req.URL.Host)
	}
	return nil
}

// CountingTransport counts every request sent through Base in Requests,
// labelled by method and status ("error" when no response came back: DNS,
// reset, timeout). Put it at the base of any auth transport so token
// refreshes are counted too: every actual HTTP request, which is what a
// forge's rate limit counts.
type CountingTransport struct {
	Base     http.RoundTripper
	Requests *prometheus.CounterVec
}

func (t *CountingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.Base.RoundTrip(req)
	status := "error"
	if resp != nil {
		status = strconv.Itoa(resp.StatusCode)
	}
	t.Requests.WithLabelValues(req.Method, status).Inc()
	return resp, err
}
