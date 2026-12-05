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
	"crypto/tls"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestPolicyRejectionRequiresGuardAndStrict(t *testing.T) {
	for _, guard := range []bool{false, true} {
		for _, policy := range []PQPolicy{{}, {RequirePQ: true}, {Profile: TLSProfileHybridCNSA}, {Profile: TLSProfileStrict}, {Profile: TLSProfileStrict, RequirePQ: true}} {
			t.Run(fmt.Sprintf("%v/%v", guard, policy), func(t *testing.T) {
				o, logs := newTestObserver(t, policy)
				o.rejecting = guard && policy.Profile == TLSProfileStrict
				_, err := pqHandshake(t, o, tls.VersionTLS12, curves(tls.X25519))
				if (err != nil) != o.rejecting {
					t.Fatalf("rejecting=%v: %v", o.rejecting, err)
				}
				clients := o.RecentClients()
				if len(clients) == 0 {
					t.Fatal("missing client address")
				}
				for _, c := range clients {
					if c.IP != "127.0.0.1" || c.Count != 1 || c.Groups == "" || c.Rejected != o.rejecting {
						t.Fatal(c)
					}
				}
				if !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), "remote_addr=127.0.0.1:") {
					t.Fatal(logs.String())
				}
			})
		}
	}
}

func TestRecentTLSClientsBoundedExpiresAndCounts(t *testing.T) {
	o, _ := newTestObserver(t, PQPolicy{})
	now := time.Unix(100, 0)
	o.now = func() time.Time { return now }
	o.recordClient("[2001:db8::1]:1", "CN=client", ListenerKafka, "classical_cert", "[X25519]", false)
	now = now.Add(time.Second)
	o.recordClient("[2001:db8::1]:2", "CN=client", ListenerKafka, "classical_cert", "[X25519]", false)
	got := o.RecentClients()
	if len(got) != 1 || got[0].Count != 2 || got[0].Subject != "CN=client" || got[0].LastSeen.Sub(got[0].FirstSeen) != time.Second {
		t.Fatal(got)
	}
	for i := 0; i < MaxWeakTLSClients; i++ {
		now = now.Add(time.Millisecond)
		o.recordClient(fmt.Sprintf("10.0.%d.%d:5", i/256, i%256), "", ListenerKafka, "classical_kex", "[X25519]", false)
	}
	got = o.RecentClients()
	if len(got) != MaxWeakTLSClients {
		t.Fatal(len(got))
	}
	for _, c := range got {
		if c.IP == "2001:db8::1" {
			t.Fatal("oldest client not evicted")
		}
	}
	now = now.Add(WeakTLSClientTTL)
	if got = o.RecentClients(); len(got) != 0 {
		t.Fatal("expired entries retained", got)
	}
}

func TestWeakClientLogsRateLimitedPerIPAndReason(t *testing.T) {
	o, logs := newTestObserver(t, PQPolicy{})
	state := tls.ConnectionState{Version: tls.VersionTLS13, CurveID: tls.X25519, CipherSuite: tls.TLS_AES_256_GCM_SHA384}
	for _, remote := range []string{"192.0.2.1:1", "192.0.2.1:2", "192.0.2.2:1"} {
		o.observeClient(state, ListenerKafka, remote, "[X25519]")
	}
	if strings.Count(logs.String(), "reason=classical_kex") != 2 {
		t.Fatal(logs.String())
	}
	if len(o.RecentClients()) != 4 {
		t.Fatal(o.RecentClients())
	}
}

func TestHybridClientsReportStrictReadinessFromClientHello(t *testing.T) {
	for _, tc := range []struct {
		name   string
		groups []tls.CurveID
		ready  bool
	}{
		{"hybrid only", []tls.CurveID{tls.SecP384r1MLKEM1024}, false},
		{"default hybrid", []tls.CurveID{tls.X25519MLKEM768}, false},
		{"strict", []tls.CurveID{tls.MLKEM1024}, true},
		{"offers strict but negotiates hybrid", []tls.CurveID{tls.SecP384r1MLKEM1024, tls.MLKEM1024}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, logs := newTestObserver(t, PQPolicy{Profile: TLSProfileHybridCNSA})
			state, err := pqHandshake(t, o, tls.VersionTLS13, curves(tc.groups...))
			if err != nil {
				t.Fatal(err)
			}
			matches := 0
			for _, client := range o.RecentClients() {
				if client.Reason == "not_strict_ready" {
					matches++
					if client.Rejected || client.IP != "127.0.0.1" {
						t.Fatal(client)
					}
				}
			}
			if (matches == 0) != tc.ready {
				t.Fatalf("ready=%v matches=%d negotiated=%v logs=%s", tc.ready, matches, state.CurveID, logs.String())
			}
		})
	}
}

func TestWarningFloodHasGlobalBudgetAndSummary(t *testing.T) {
	o, logs := newTestObserver(t, PQPolicy{Profile: TLSProfileStrict})
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	o.now = func() time.Time { return now }
	o.limiter.now = o.now
	for i := 0; i < 10000; i++ {
		_ = o.reject(ListenerKafka, fmt.Sprintf("[2001:db8::%x]:9092", i+1), false, "[X25519]")
	}
	if n := strings.Count(logs.String(), "level=WARN"); n != maxWarningsPerReason {
		t.Fatalf("unbounded warning flood: %d", n)
	}
	if len(o.limiter.last) > maxWarningsPerReason || len(o.clients) != MaxWeakTLSClients || len(o.pending) != maxPendingRejections {
		t.Fatal("unbounded retained state", len(o.limiter.last), len(o.clients), len(o.pending))
	}
	now = now.Add(time.Hour)
	_ = o.reject(ListenerKafka, "192.0.2.1:9092", false, "[X25519]")
	if !strings.Contains(logs.String(), "suppressed=9936") {
		t.Fatal("missing aggregate suppression summary")
	}
}
