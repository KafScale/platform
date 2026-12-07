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

package authn

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func rejectHandshake(t *testing.T, options TLSOptions, client *tls.Config) (error, error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	done := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			done <- err
			return
		}
		_, _, err = options.Authenticate(context.Background(), conn)
		_ = conn.Close()
		done <- err
	}()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	clientErr := tls.Client(conn, client).HandshakeContext(ctx)
	_ = conn.Close()
	return clientErr, <-done
}

func TestRejectedKeyExchangeSendsHandshakeFailure(t *testing.T) {
	for _, policy := range []PQPolicy{{Profile: TLSProfileStrict}, {Profile: TLSProfileStrict, RequirePQ: true}} {
		t.Run(fmt.Sprint(policy), func(t *testing.T) {
			p := newTestPKI(t)
			observer, logs := newTestObserver(t, policy)
			options := p.options
			options.Observer = observer
			a, _, _ := p.certificate(t, "spiffe://test/a", false, false)
			client := &tls.Config{RootCAs: p.roots, ServerName: "localhost", MinVersion: tls.VersionTLS13, CurvePreferences: []tls.CurveID{tls.X25519, tls.CurveP256, tls.CurveP384}, Certificates: []tls.Certificate{a}}
			clientErr, serverErr := rejectHandshake(t, options, client)
			if clientErr == nil || !strings.Contains(clientErr.Error(), "handshake failure") || strings.Contains(clientErr.Error(), "internal error") {
				t.Fatal("the client must see handshake_failure", clientErr)
			}
			if !errors.Is(serverErr, ErrKeyExchangeRejected) || strings.Contains(serverErr.Error(), "tls: tls:") {
				t.Fatal("the server must report the policy rejection once", serverErr)
			}
			if testutil.ToFloat64(observer.rejected.WithLabelValues("classical_fallback")) != 1 {
				t.Fatal("rejection not counted")
			}
			text := logs.String()
			if strings.Count(text, "proxy TLS handshake rejected by the post-quantum policy") != 1 || !strings.Contains(text, "level=WARN") || !strings.Contains(text, "remote_addr=127.0.0.1:") || strings.Contains(text, "tls: tls:") {
				t.Fatal("expected one clear WARN", text)
			}
			if observer.ConsumeRejection("127.0.0.1:1") {
				t.Fatal("an unknown address must not count as rejected")
			}
		})
	}
}

func TestKafkaOldTLSRejectionIsVisibleInEveryMode(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy PQPolicy
		guard  bool
	}{
		{"off", PQPolicy{}, false},
		{"strict-guard-off", PQPolicy{Profile: TLSProfileStrict}, false},
		{"observe", PQPolicy{Profile: TLSProfileHybridCNSA}, true},
		{"require-pq", PQPolicy{RequirePQ: true}, true},
		{"strict", PQPolicy{Profile: TLSProfileStrict}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPKI(t)
			o, logs := newTestObserver(t, tc.policy)
			o.rejecting = tc.guard && tc.policy.Profile == TLSProfileStrict
			options := p.options
			options.Observer = o
			clientErr, serverErr := rejectHandshake(t, options, &tls.Config{RootCAs: p.roots, ServerName: "localhost", MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12, CurvePreferences: []tls.CurveID{tls.X25519}})
			if clientErr == nil || !strings.Contains(clientErr.Error(), "protocol version") || !errors.Is(serverErr, ErrTLSVersionRejected) || errors.Is(serverErr, ErrKeyExchangeRejected) {
				t.Fatal("TLS 1.2 must fail with protocol_version", clientErr, serverErr)
			}
			clients := o.RecentClients()
			if len(clients) != 1 || clients[0].Reason != "old_tls" || !clients[0].Rejected || clients[0].Listener != ListenerKafka || clients[0].Count != 1 || clients[0].IP != "127.0.0.1" {
				t.Fatal("TLS version rejection missing or misclassified", clients)
			}
			if testutil.ToFloat64(o.rejected.WithLabelValues("old_tls")) != 1 || testutil.ToFloat64(o.rejected.WithLabelValues("classical_fallback")) != 0 || testutil.ToFloat64(o.weak.WithLabelValues("old_tls")) != 0 {
				t.Fatal("TLS version rejection must be counted once, separately from accepted weak sessions")
			}
			if text := logs.String(); strings.Count(text, "reason=old_tls") != 1 || !strings.Contains(text, "level=WARN") || !strings.Contains(text, "listener=kafka") {
				t.Fatal("expected one version rejection WARN", text)
			}
		})
	}
}

func TestRequirePQAcceptsEveryMLKEMGroup(t *testing.T) {
	policy := PQPolicy{RequirePQ: true}
	config := &tls.Config{}
	policy.Apply(config)
	if fmt.Sprint(config.CurvePreferences) != fmt.Sprint(pqGroups) || config.MinVersion != tls.VersionTLS13 {
		t.Fatal("requirePQ must set the ML-KEM groups", config.CurvePreferences, config.MinVersion)
	}
	config.CurvePreferences[0] = tls.X25519
	if !IsPQGroup(tls.X25519MLKEM768) || policy.Groups()[0] != tls.X25519MLKEM768 {
		t.Fatal("Groups must return a copy")
	}
	observer, _ := newTestObserver(t, policy)
	for _, client := range []*tls.Config{{MinVersion: tls.VersionTLS13}, curves(tls.X25519MLKEM768, tls.X25519), curves(tls.MLKEM1024)} {
		state, err := pqHandshake(t, observer, tls.VersionTLS12, client)
		if err != nil || !IsPQGroup(state.CurveID) {
			t.Fatal("requirePQ rejected an ML-KEM client", state.CurveID, err)
		}
	}
	if (PQPolicy{}).Groups() != nil || !(PQPolicy{}).Accepts(tls.X25519) {
		t.Fatal("the default policy must accept every group")
	}
}

func TestPendingRejectionsAreBounded(t *testing.T) {
	observer, _ := newTestObserver(t, PQPolicy{RequirePQ: true})
	now := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	observer.now = func() time.Time { return now }
	for i := 0; i < maxPendingRejections; i++ {
		now = time.Date(2026, 12, 4, 10, 0, 0, i*int(time.Millisecond), time.UTC)
		_ = observer.reject(ListenerKafka, fmt.Sprintf("10.0.0.1:%d", i), false, "[X25519]")
	}
	if len(observer.pending) != maxPendingRejections {
		t.Fatal("the pending set should fill to its cap", len(observer.pending))
	}
	now = now.Add(time.Millisecond)
	_ = observer.reject(ListenerKafka, fmt.Sprintf("10.0.0.1:%d", maxPendingRejections), false, "[X25519]")
	if len(observer.pending) != maxPendingRejections {
		t.Fatal("the pending set must stay bounded", len(observer.pending))
	}
	if observer.ConsumeRejection("10.0.0.1:0") {
		t.Fatal("the oldest rejection is evicted when the set is full")
	}
	if !observer.ConsumeRejection("10.0.0.1:1") {
		t.Fatal("a still-fresh rejection must survive when the set is full")
	}
	last := fmt.Sprintf("10.0.0.1:%d", maxPendingRejections)
	if !observer.ConsumeRejection(last) || observer.ConsumeRejection(last) {
		t.Fatal("the newest rejection must be recorded and consumed once")
	}

	now = time.Date(2026, 12, 4, 11, 0, 0, 0, time.UTC)
	_ = observer.reject(ListenerKafka, "10.0.0.9:1", false, "[X25519]")
	_ = observer.reject(ListenerKafka, "10.0.0.9:2", false, "[X25519]")
	now = now.Add(pendingRejectionTTL)
	if observer.ConsumeRejection("10.0.0.9:1") {
		t.Fatal("an expired rejection must not be consumed")
	}
	_ = observer.reject(ListenerKafka, "10.0.0.9:3", false, "[X25519]")
	if _, stale := observer.pending["10.0.0.9:2"]; stale || len(observer.pending) != 1 {
		t.Fatal("expired rejections must be dropped before a new one is stored", observer.pending)
	}
	if !observer.ConsumeRejection("10.0.0.9:3") {
		t.Fatal("a rejection recorded after expired ones were dropped must be kept")
	}

	if remoteAddr(nil) != "" {
		t.Fatal("a nil conn has no address")
	}
	if err := observer.reject(ListenerKafka, "", true, "[X25519MLKEM768]"); !errors.Is(err, ErrKeyExchangeRejected) || !strings.Contains(err.Error(), "profile_mismatch") {
		t.Fatal(err)
	}
}
