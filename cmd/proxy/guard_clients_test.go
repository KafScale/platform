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
