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
	if len(o.RecentClients()) != 2 {
		t.Fatal(o.RecentClients())
	}
}
