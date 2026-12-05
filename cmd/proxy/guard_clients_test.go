// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// This project is supported and financed by Scalytics, Inc. (www.scalytics.io).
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

package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

type guardReviewFunc func(context.Context, *authenticationv1.TokenReview, metav1.CreateOptions) (*authenticationv1.TokenReview, error)

func (f guardReviewFunc) Create(ctx context.Context, r *authenticationv1.TokenReview, o metav1.CreateOptions) (*authenticationv1.TokenReview, error) {
	return f(ctx, r, o)
}

func TestGuardClientsEndpointAuthenticationAndRuntime(t *testing.T) {
	user := "system:serviceaccount:kafscale:console"
	for _, tc := range []struct {
		name, token, subject          string
		audience, authenticated, fail bool
		want                          int
	}{
		{name: "missing token", want: 401},
		{name: "invalid token", token: "invalid", want: 401},
		{name: "wrong service account", token: "other", subject: "system:serviceaccount:other:console", audience: true, authenticated: true, want: 403},
		{name: "wrong audience", token: "api-token", subject: user, authenticated: true, want: 401},
		{name: "review unavailable", token: "token", fail: true, want: 503},
		{name: "console", token: "console-token", subject: user, audience: true, authenticated: true, want: 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			reviewer := guardReviewFunc(func(ctx context.Context, r *authenticationv1.TokenReview, _ metav1.CreateOptions) (*authenticationv1.TokenReview, error) {
				calls++
				if r.Spec.Token != tc.token || len(r.Spec.Audiences) != 1 || r.Spec.Audiences[0] != authn.GuardAudience {
					t.Fatal(r.Spec)
				}
				if tc.fail {
					return nil, errors.New("unavailable")
				}
				result := &authenticationv1.TokenReview{Status: authenticationv1.TokenReviewStatus{Authenticated: tc.authenticated, User: authenticationv1.UserInfo{Username: tc.subject}}}
				if tc.audience {
					result.Status.Audiences = []string{authn.GuardAudience}
				}
				return result, nil
			})
			observer := authn.NewTLSObserver(authn.PQPolicy{Profile: authn.TLSProfileStrict}, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute, false)
			h := &guardClientsHandler{observer: observer, reviewer: reviewer, allowed: user, now: time.Now, cache: map[[32]byte]guardTokenResult{}, slots: make(chan struct{}, 4)}
			request := httptest.NewRequest("GET", "/tls/clients", nil)
			if tc.token != "" {
				request.Header.Set("Authorization", "Bearer "+tc.token)
			}
			response := httptest.NewRecorder()
			h.ServeHTTP(response, request)
			if response.Code != tc.want {
				t.Fatal(response.Code, response.Body.String())
			}
			if tc.token == "" && calls != 0 {
				t.Fatal("missing credentials must not call TokenReview")
			}
			if tc.want == 200 {
				var snapshot authn.TLSClientSnapshot
				if err := json.Unmarshal(response.Body.Bytes(), &snapshot); err != nil || snapshot.Rejecting || snapshot.Profile != authn.TLSProfileStrict || snapshot.Clients == nil {
					t.Fatal(snapshot, err)
				}
			}
		})
	}
}

func TestGuardClientsCachesOnlyWithinTokenExpiry(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	payload, _ := json.Marshal(map[string]any{"exp": now.Add(2 * time.Second).Unix()})
	token := "header." + base64.RawURLEncoding.EncodeToString(payload) + ".signature"
	calls := 0
	h := &guardClientsHandler{allowed: "console", now: func() time.Time { return now }, cache: map[[32]byte]guardTokenResult{}, slots: make(chan struct{}, 4), reviewer: guardReviewFunc(func(context.Context, *authenticationv1.TokenReview, metav1.CreateOptions) (*authenticationv1.TokenReview, error) {
		calls++
		return &authenticationv1.TokenReview{Status: authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: []string{authn.GuardAudience}, User: authenticationv1.UserInfo{Username: "console"}}}, nil
	})}
	r := httptest.NewRequest("GET", "/tls/clients", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	first, second := h.authorize(r), h.authorize(r)
	if first != http.StatusOK || second != http.StatusOK || calls != 1 {
		t.Fatal(calls)
	}
	now = now.Add(2 * time.Second)
	_ = h.authorize(r)
	if calls != 2 {
		t.Fatal("cached token outlived expiry", calls)
	}
}

func TestGuardTokenReviewBudgetIsBounded(t *testing.T) {
	now := time.Now()
	calls := 0
	h := &guardClientsHandler{allowed: "console", now: func() time.Time { return now }, cache: map[[32]byte]guardTokenResult{}, slots: make(chan struct{}, 4), reviewer: guardReviewFunc(func(context.Context, *authenticationv1.TokenReview, metav1.CreateOptions) (*authenticationv1.TokenReview, error) {
		calls++
		return &authenticationv1.TokenReview{}, nil
	})}
	for i := 0; i < 1000; i++ {
		r := httptest.NewRequest("GET", "/tls/clients", nil)
		r.RemoteAddr = fmt.Sprintf("192.0.2.%d:1234", i%128)
		r.Header.Set("Authorization", fmt.Sprintf("Bearer token-%d", i))
		code := h.authorize(r)
		if code != http.StatusUnauthorized && code != http.StatusServiceUnavailable {
			t.Fatal(code)
		}
	}
	if calls != 64 || len(h.cache) > 128 {
		t.Fatal("unbounded review requests or cache", calls, len(h.cache))
	}
	now = now.Add(time.Minute)
	r := httptest.NewRequest("GET", "/tls/clients", nil)
	r.Header.Set("Authorization", "Bearer fresh-token")
	_ = h.authorize(r)
	if calls != 65 {
		t.Fatal("review budget did not recover", calls)
	}
}

func TestGuardHandlerConfigurationFailsClosed(t *testing.T) {
	t.Setenv(authn.GuardConsoleUserEnv, "console")
	for _, tc := range []struct {
		name, host  string
		fail, ready bool
	}{
		{name: "outside Kubernetes", fail: true},
		{name: "invalid API endpoint", host: "://invalid"},
		{name: "configured reviewer", host: "https://127.0.0.1", ready: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newGuardClientsHandler(nil, func() (*rest.Config, error) {
				if tc.fail {
					return nil, errors.New("no cluster config")
				}
				return &rest.Config{Host: tc.host}, nil
			})
			if (h.reviewer != nil) != tc.ready || h.allowed != "console" {
				t.Fatal("wrong authentication configuration", h.reviewer, h.allowed)
			}
		})
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	handler := proxyGuardClientsHandler(nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/tls/clients", nil))
	if w.Code != http.StatusUnauthorized {
		t.Fatal(w.Code)
	}
}

func TestGuardHandlerMethodsAndUnavailableObserver(t *testing.T) {
	h := &guardClientsHandler{allowed: "console", now: time.Now, cache: map[[32]byte]guardTokenResult{}, slots: make(chan struct{}, 1), reviewer: guardReviewFunc(func(context.Context, *authenticationv1.TokenReview, metav1.CreateOptions) (*authenticationv1.TokenReview, error) {
		return &authenticationv1.TokenReview{Status: authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: []string{authn.GuardAudience}, User: authenticationv1.UserInfo{Username: "console"}}}, nil
	})}
	for _, tc := range []struct {
		method string
		code   int
	}{{"POST", http.StatusMethodNotAllowed}, {"GET", http.StatusServiceUnavailable}} {
		r := httptest.NewRequest(tc.method, "/tls/clients", nil)
		r.Header.Set("Authorization", "Bearer token")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.code {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	h.slots <- struct{}{}
	r := httptest.NewRequest("GET", "/tls/clients", nil)
	r.Header.Set("Authorization", "Bearer busy-token")
	if code := h.authorize(r); code != http.StatusServiceUnavailable {
		t.Fatal(code)
	}
	h.reviewer = nil
	if code := h.authorize(r); code != http.StatusServiceUnavailable {
		t.Fatal(code)
	}
}

func TestGuardTokenCacheIsBoundedAndRejectsMalformedExpiry(t *testing.T) {
	now := time.Now()
	calls := 0
	h := &guardClientsHandler{allowed: "console", now: func() time.Time { return now }, cache: map[[32]byte]guardTokenResult{}, slots: make(chan struct{}, 1), reviewer: guardReviewFunc(func(context.Context, *authenticationv1.TokenReview, metav1.CreateOptions) (*authenticationv1.TokenReview, error) {
		calls++
		return &authenticationv1.TokenReview{Status: authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: []string{authn.GuardAudience}, User: authenticationv1.UserInfo{Username: "console"}}}, nil
	})}
	payload, _ := json.Marshal(map[string]any{"exp": now.Add(time.Hour).Unix()})
	for window := 0; window < 3; window++ {
		for i := 0; i < 64; i++ {
			token := fmt.Sprintf("header.%s.signature-%d-%d", base64.RawURLEncoding.EncodeToString(payload), window, i)
			r := httptest.NewRequest("GET", "/tls/clients", nil)
			r.RemoteAddr = fmt.Sprintf("192.0.2.%d:1234", i)
			r.Header.Set("Authorization", "Bearer "+token)
			if code := h.authorize(r); code != http.StatusOK {
				t.Fatal(code)
			}
		}
		now = now.Add(time.Minute)
	}
	if len(h.cache) != 128 {
		t.Fatal("cache is not bounded", len(h.cache))
	}
	oldest := fmt.Sprintf("header.%s.signature-0-0", base64.RawURLEncoding.EncodeToString(payload))
	latest := fmt.Sprintf("header.%s.signature-2-63", base64.RawURLEncoding.EncodeToString(payload))
	if _, present := h.cache[sha256.Sum256([]byte(oldest))]; present {
		t.Fatal("oldest token retained")
	}
	if _, present := h.cache[sha256.Sum256([]byte(latest))]; !present {
		t.Fatal("latest token evicted")
	}
	for _, token := range []string{"header.%.signature", "header.e30.signature"} {
		before := calls
		for i := 0; i < 2; i++ {
			r := httptest.NewRequest("GET", "/tls/clients", nil)
			r.Header.Set("Authorization", "Bearer "+token)
			_ = h.authorize(r)
		}
		if calls != before+2 {
			t.Fatal("malformed expiry was cached", token, calls-before)
		}
	}
}

func TestGuardReviewJunkCannotDisplaceAcceptedToken(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	payload, _ := json.Marshal(map[string]any{"exp": now.Add(time.Hour).Unix()})
	token := "header." + base64.RawURLEncoding.EncodeToString(payload) + ".console"
	calls := 0
	h := &guardClientsHandler{allowed: "console", now: func() time.Time { return now }, cache: map[[32]byte]guardTokenResult{}, slots: make(chan struct{}, 3), reviewer: guardReviewFunc(func(_ context.Context, r *authenticationv1.TokenReview, _ metav1.CreateOptions) (*authenticationv1.TokenReview, error) {
		calls++
		if r.Spec.Token == token {
			return &authenticationv1.TokenReview{Status: authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: []string{authn.GuardAudience}, User: authenticationv1.UserInfo{Username: "console"}}}, nil
		}
		return &authenticationv1.TokenReview{}, nil
	})}
	request := func(token, remote string) int {
		r := httptest.NewRequest("GET", "/tls/clients", nil)
		r.RemoteAddr = remote
		r.Header.Set("Authorization", "Bearer "+token)
		return h.authorize(r)
	}
	if code := request(token, "192.0.2.1:1"); code != 200 {
		t.Fatal(code)
	}
	for i := 0; i < 100; i++ {
		_ = request(fmt.Sprintf("junk-%d", i), "[2001:db8::1]:1")
	}
	if calls != 9 || len(h.cache) != 1 {
		t.Fatal("source budget or deny caching failed", calls, len(h.cache))
	}
	for i := 0; i < 100; i++ {
		_ = request(fmt.Sprintf("other-junk-%d", i), fmt.Sprintf("192.0.2.%d:1", i+2))
	}
	if calls != 64 || len(h.cache) != 1 {
		t.Fatal(calls, len(h.cache))
	}
	for i := 0; i < cap(h.slots); i++ {
		h.slots <- struct{}{}
	}
	now = now.Add(31 * time.Second)
	if code := request(token, "192.0.2.1:2"); code != 200 || calls != 65 {
		t.Fatal("junk blocked accepted token refresh", code, calls)
	}
	for i := 0; i < 4; i++ {
		h.mu.Lock()
		delete(h.cache, sha256.Sum256([]byte(token)))
		h.mu.Unlock()
		code := request(token, "192.0.2.1:2")
		if (code == 200) != (i < 3) {
			t.Fatal("reserved budget not bounded", i, code)
		}
	}
	now = now.Add(time.Minute)
	h.reservedSlots <- struct{}{}
	if code := request(token, "192.0.2.1:2"); code != 503 {
		t.Fatal("reserved concurrency not bounded", code)
	}
}

func TestGuardReviewSourceWithoutPort(t *testing.T) {
	h := &guardClientsHandler{allowed: "console", now: time.Now, cache: map[[32]byte]guardTokenResult{}, slots: make(chan struct{}, 3), reviewer: guardReviewFunc(func(context.Context, *authenticationv1.TokenReview, metav1.CreateOptions) (*authenticationv1.TokenReview, error) {
		return &authenticationv1.TokenReview{}, nil
	})}
	for i := 0; i < 9; i++ {
		r := httptest.NewRequest("GET", "/tls/clients", nil)
		r.RemoteAddr = "local-source"
		r.Header.Set("Authorization", fmt.Sprintf("Bearer junk-%d", i))
		if code := h.authorize(r); (code == 401) != (i < 8) {
			t.Fatal(i, code)
		}
	}
}
