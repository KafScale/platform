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
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	authenticationclient "k8s.io/client-go/kubernetes/typed/authentication/v1"
	"k8s.io/client-go/rest"
)

type guardTokenReviewer interface {
	Create(context.Context, *authenticationv1.TokenReview, metav1.CreateOptions) (*authenticationv1.TokenReview, error)
}

type guardTokenResult struct {
	code  int
	until time.Time
}
type guardClientsHandler struct {
	observer    *authn.TLSObserver
	reviewer    guardTokenReviewer
	allowed     string
	now         func() time.Time
	mu          sync.Mutex
	cache       map[[sha256.Size]byte]guardTokenResult
	slots       chan struct{}
	reviewAt    time.Time
	reviewCount int
}

func proxyGuardClientsHandler(observer *authn.TLSObserver) http.Handler {
	return newGuardClientsHandler(observer, rest.InClusterConfig)
}

func newGuardClientsHandler(observer *authn.TLSObserver, loadConfig func() (*rest.Config, error)) *guardClientsHandler {
	h := &guardClientsHandler{observer: observer, allowed: os.Getenv(authn.GuardConsoleUserEnv), now: time.Now, cache: map[[sha256.Size]byte]guardTokenResult{}, slots: make(chan struct{}, 4)}
	config, err := loadConfig()
	if err == nil {
		config.Timeout = 2 * time.Second
		client, err := authenticationclient.NewForConfig(config)
		if err == nil {
			h.reviewer = client.TokenReviews()
		}
	}
	return h
}

func (h *guardClientsHandler) authorize(r *http.Request) int {
	token, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !found || token == "" || len(token) > 16384 || strings.ContainsAny(token, " \t\r\n") {
		return http.StatusUnauthorized
	}
	if h.reviewer == nil || h.allowed == "" {
		return http.StatusServiceUnavailable
	}
	hash := sha256.Sum256([]byte(token))
	now := h.now()
	h.mu.Lock()
	cached, known := h.cache[hash]
	if known && now.Before(cached.until) {
		h.mu.Unlock()
		return cached.code
	}
	if h.reviewAt.IsZero() || now.Sub(h.reviewAt) >= time.Minute {
		h.reviewAt, h.reviewCount = now, 0
	}
	if h.reviewCount >= 64 {
		h.mu.Unlock()
		return http.StatusServiceUnavailable
	}
	h.reviewCount++
	h.mu.Unlock()
	select {
	case h.slots <- struct{}{}:
		defer func() { <-h.slots }()
	default:
		return http.StatusServiceUnavailable
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	review, err := h.reviewer.Create(ctx, &authenticationv1.TokenReview{Spec: authenticationv1.TokenReviewSpec{Token: token, Audiences: []string{authn.GuardAudience}}}, metav1.CreateOptions{})
	if err != nil {
		return http.StatusServiceUnavailable
	}
	code := http.StatusUnauthorized
	if review.Status.Authenticated {
		audience := false
		for _, a := range review.Status.Audiences {
			audience = audience || a == authn.GuardAudience
		}
		if audience {
			code = http.StatusForbidden
			if review.Status.User.Username == h.allowed {
				code = http.StatusOK
			}
		}
	}
	until := now.Add(30 * time.Second)
	pieces := strings.Split(token, ".")
	if len(pieces) == 3 {
		payload, err := base64.RawURLEncoding.DecodeString(pieces[1])
		var claims struct {
			Exp int64 `json:"exp"`
		}
		if err == nil && json.Unmarshal(payload, &claims) == nil && claims.Exp > 0 {
			if expiry := time.Unix(claims.Exp, 0); expiry.Before(until) {
				until = expiry
			}
		} else {
			until = now
		}
	} else {
		until = now
	}
	h.mu.Lock()
	if len(h.cache) >= 128 {
		for key := range h.cache {
			delete(h.cache, key)
			break
		}
	}
	h.cache[hash] = guardTokenResult{code: code, until: until}
	h.mu.Unlock()
	return code
}

func (h *guardClientsHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if code := h.authorize(r); code != http.StatusOK {
		http.Error(w, http.StatusText(code), code)
		return
	}
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if h.observer == nil {
		http.Error(w, "TLS observer unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(h.observer.ClientSnapshot())
}
