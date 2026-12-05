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
	"net"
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
	order uint64
}
type guardClientsHandler struct {
	observer      *authn.TLSObserver
	reviewer      guardTokenReviewer
	allowed       string
	now           func() time.Time
	mu            sync.Mutex
	cache         map[[sha256.Size]byte]guardTokenResult
	slots         chan struct{}
	reviewAt      time.Time
	reviewCount   int
	sources       map[string]int
	accepted      [sha256.Size]byte
	acceptedUntil time.Time
	reservedCount int
	reservedSlots chan struct{}
	cacheOrder    uint64
}

func proxyGuardClientsHandler(observer *authn.TLSObserver) http.Handler {
	return newGuardClientsHandler(observer, rest.InClusterConfig)
}

func newGuardClientsHandler(observer *authn.TLSObserver, loadConfig func() (*rest.Config, error)) *guardClientsHandler {
	h := &guardClientsHandler{observer: observer, allowed: os.Getenv(authn.GuardConsoleUserEnv), now: time.Now, cache: map[[sha256.Size]byte]guardTokenResult{}, slots: make(chan struct{}, 3)}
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
		h.sources = map[string]int{}
		h.reservedCount = 0
	}
	slots := h.slots
	if hash == h.accepted && now.Before(h.acceptedUntil) {
		if h.reservedCount >= 4 {
			h.mu.Unlock()
			return http.StatusServiceUnavailable
		}
		h.reservedCount++
		if h.reservedSlots == nil {
			h.reservedSlots = make(chan struct{}, 1)
		}
		slots = h.reservedSlots
	} else {
		source, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			source = r.RemoteAddr
		}
		if ip := net.ParseIP(source); ip != nil {
			source = ip.String()
		}
		if h.reviewCount >= 64 || h.sources[source] >= 8 {
			h.mu.Unlock()
			return http.StatusServiceUnavailable
		}
		h.reviewCount++
		h.sources[source]++
	}
	h.mu.Unlock()
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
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
	expiry := now
	pieces := strings.Split(token, ".")
	if len(pieces) == 3 {
		payload, err := base64.RawURLEncoding.DecodeString(pieces[1])
		var claims struct {
			Exp int64 `json:"exp"`
		}
		if err == nil && json.Unmarshal(payload, &claims) == nil && claims.Exp > 0 {
			expiry = time.Unix(claims.Exp, 0)
		}
	}
	if code != http.StatusOK || !expiry.After(now) {
		return code
	}
	until := minTime(now.Add(30*time.Second), expiry)
	h.mu.Lock()
	if len(h.cache) >= 128 {
		var oldest [sha256.Size]byte
		var order uint64
		for key, entry := range h.cache {
			if order == 0 || entry.order < order {
				oldest, order = key, entry.order
			}
		}
		delete(h.cache, oldest)
	}
	h.cacheOrder++
	h.cache[hash] = guardTokenResult{code: code, until: until, order: h.cacheOrder}
	h.accepted, h.acceptedUntil = hash, expiry
	h.mu.Unlock()
	return code
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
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
