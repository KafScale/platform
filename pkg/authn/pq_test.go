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
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newTestObserver(t *testing.T, policy PQPolicy) (*TLSObserver, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	return NewTLSObserver(policy, slog.New(slog.NewTextHandler(logs, nil)), time.Hour), logs
}

func pqHandshake(t *testing.T, observer *TLSObserver, minVersion uint16, client *tls.Config) (tls.ConnectionState, error) {
	t.Helper()
	cert, roots, err := selfTestCertificate()
	if err != nil {
		t.Fatal(err)
	}
	server := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: minVersion}
	observer.Configure(server, ListenerLFSHTTP)
	client.RootCAs = roots
	client.ServerName = selfTestName
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	var state tls.ConnectionState
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			done <- err
			return
		}
		secured := tls.Server(conn, server)
		err = secured.HandshakeContext(ctx)
		if err == nil {
			state = secured.ConnectionState()
		}
		_ = conn.Close()
		done <- err
	}()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_ = tls.Client(conn, client).HandshakeContext(ctx)
	_ = conn.Close()
	err = <-done
	return state, err
}

func curves(groups ...tls.CurveID) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, CurvePreferences: groups}
}

func TestParsePQPolicy(t *testing.T) {
	for _, tc := range []struct {
		profile, require string
		want             PQPolicy
	}{
		{"", "", PQPolicy{}},
		{" hybrid-cnsa ", "false", PQPolicy{Profile: TLSProfileHybridCNSA}},
		{TLSProfileStrict, "0", PQPolicy{Profile: TLSProfileStrict}},
		{"", "TRUE", PQPolicy{RequirePQ: true}},
		{"", "1", PQPolicy{RequirePQ: true}},
	} {
		got, err := ParsePQPolicy(tc.profile, tc.require)
		if err != nil || got != tc.want {
			t.Fatal(tc, got, err)
		}
	}
	for _, tc := range [][2]string{{"cnsa2", ""}, {"PQ-STRICT", ""}, {"", "yes"}} {
		if _, err := ParsePQPolicy(tc[0], tc[1]); err == nil {
			t.Fatal("accepted", tc)
		}
	}
	t.Setenv(TLSProfileEnv, TLSProfileStrict)
	t.Setenv(TLSRequirePQEnv, "true")
	if got, err := LoadPQPolicy(); err != nil || got != (PQPolicy{Profile: TLSProfileStrict, RequirePQ: true}) {
		t.Fatal(got, err)
	}
	if GroupName(0) != "none" || GroupName(tls.MLKEM1024) != "MLKEM1024" {
		t.Fatal("group names")
	}
}

func TestDefaultPolicyNeverSetsCurvePreferences(t *testing.T) {
	observer, _ := newTestObserver(t, PQPolicy{})
	config := &tls.Config{}
	observer.Configure(config, ListenerKafka)
	if config.CurvePreferences != nil || config.GetConfigForClient != nil || config.MinVersion != 0 {
		t.Fatal("default policy changed the TLS config")
	}
	if config.VerifyConnection == nil {
		t.Fatal("default policy did not hook handshake observation")
	}
	p := newTestPKI(t)
	options := p.options
	options.Observer = observer
	a, _, _ := p.certificate(t, "spiffe://test/a", false, false)
	if principal, err := p.authenticate(t, &a, options, nil); err != nil || principal != "service-a" {
		t.Fatal(principal, err)
	}
	config, _, err := options.Config()
	if err != nil || config.CurvePreferences != nil {
		t.Fatal("Config sets CurvePreferences", err)
	}
	if testutil.ToFloat64(observer.handshakes.WithLabelValues("X25519MLKEM768")) != 1 {
		t.Fatal("Kafka listener handshake not counted")
	}
	if testutil.ToFloat64(observer.weak.WithLabelValues("classical_cert")) != 2 {
		t.Fatal("server and peer certificates not checked once each")
	}
}

func TestDefaultDialNegotiatesX25519MLKEM768(t *testing.T) {
	observer, logs := newTestObserver(t, PQPolicy{})
	state, err := pqHandshake(t, observer, tls.VersionTLS13, &tls.Config{MinVersion: tls.VersionTLS13})
	if err != nil || state.CurveID != tls.X25519MLKEM768 {
		t.Fatal(state.CurveID, err)
	}
	if !strings.Contains(logs.String(), "negotiated_group=X25519MLKEM768") || !strings.Contains(logs.String(), "pq=true") {
		t.Fatal("handshake not logged", logs.String())
	}
	if testutil.ToFloat64(observer.weak.WithLabelValues("classical_kex")) != 0 || testutil.ToFloat64(observer.weak.WithLabelValues("weak_suite")) != 0 {
		t.Fatal("default PQ session warned")
	}
}

func TestRequirePQ(t *testing.T) {
	observer, _ := newTestObserver(t, PQPolicy{})
	state, err := pqHandshake(t, observer, tls.VersionTLS13, curves(tls.X25519))
	if err != nil || state.CurveID != tls.X25519 {
		t.Fatal("classical client rejected with require PQ off", err)
	}
	if testutil.ToFloat64(observer.weak.WithLabelValues("classical_kex")) != 1 {
		t.Fatal("classical_kex not counted")
	}
	observer, logs := newTestObserver(t, PQPolicy{RequirePQ: true})
	if _, err := pqHandshake(t, observer, tls.VersionTLS13, curves(tls.X25519, tls.CurveP256)); err == nil {
		t.Fatal("classical client accepted with require PQ on")
	}
	if testutil.ToFloat64(observer.rejected.WithLabelValues("classical_fallback")) != 1 || !strings.Contains(logs.String(), "reason=classical_fallback") {
		t.Fatal("classical_fallback not counted or logged", logs.String())
	}
	for _, group := range []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024} {
		state, err := pqHandshake(t, observer, tls.VersionTLS13, curves(group))
		if err != nil || state.CurveID != group {
			t.Fatal(group, err)
		}
	}
	if _, err := pqHandshake(t, observer, tls.VersionTLS12, &tls.Config{MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12}); err == nil {
		t.Fatal("TLS 1.2 classical session accepted with require PQ on")
	}
	if testutil.ToFloat64(observer.rejected.WithLabelValues("classical_fallback")) != 2 {
		t.Fatal("TLS 1.2 client not rejected as classical_fallback")
	}
}

func TestProfilesNegotiateOnlyTheirGroup(t *testing.T) {
	all := []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024, tls.MLKEM1024, tls.X25519, tls.CurveP256, tls.CurveP384, tls.CurveP521}
	for profile, want := range map[string]tls.CurveID{TLSProfileHybridCNSA: tls.SecP384r1MLKEM1024, TLSProfileStrict: tls.MLKEM1024} {
		t.Run(profile, func(t *testing.T) {
			observer, _ := newTestObserver(t, PQPolicy{Profile: profile})
			config := &tls.Config{}
			observer.Configure(config, ListenerKafka)
			if len(config.CurvePreferences) != 1 || config.CurvePreferences[0] != want || config.MinVersion != tls.VersionTLS13 {
				t.Fatal("profile config", config.CurvePreferences, config.MinVersion)
			}
			state, err := pqHandshake(t, observer, tls.VersionTLS12, curves(all...))
			if err != nil || state.CurveID != want || state.Version != tls.VersionTLS13 {
				t.Fatal(state.CurveID, err)
			}
			for _, group := range all {
				state, err := pqHandshake(t, observer, tls.VersionTLS12, curves(group))
				if group == want {
					if err != nil || state.CurveID != want {
						t.Fatal(group, err)
					}
					continue
				}
				if err == nil {
					t.Fatalf("%s accepted %s", profile, group)
				}
			}
			if testutil.ToFloat64(observer.rejected.WithLabelValues("classical_fallback")) != 4 || testutil.ToFloat64(observer.rejected.WithLabelValues("profile_mismatch")) != 3 {
				t.Fatal("rejections not counted by reason")
			}
			if testutil.ToFloat64(observer.handshakes.WithLabelValues(GroupName(want))) != 2 {
				t.Fatal("profile handshakes not counted")
			}
		})
	}
}

func TestStrictNeverNegotiatesClassicalGroup(t *testing.T) {
	observer, _ := newTestObserver(t, PQPolicy{Profile: TLSProfileStrict})
	for _, client := range []*tls.Config{{}, curves(tls.X25519), curves(tls.CurveP384, tls.MLKEM1024), curves(tls.X25519MLKEM768, tls.X25519), {MaxVersion: tls.VersionTLS12}} {
		state, err := pqHandshake(t, observer, tls.VersionTLS12, client)
		if err == nil && state.CurveID != tls.MLKEM1024 {
			t.Fatal("pq-strict negotiated", state.CurveID)
		}
	}
	if testutil.ToFloat64(observer.weak.WithLabelValues("classical_kex")) != 0 {
		t.Fatal("pq-strict accepted a classical session")
	}
}

func TestStrictWarnsOnAES128(t *testing.T) {
	observer, logs := newTestObserver(t, PQPolicy{Profile: TLSProfileStrict})
	state, err := pqHandshake(t, observer, tls.VersionTLS13, &tls.Config{MinVersion: tls.VersionTLS13, CurvePreferences: []tls.CurveID{tls.MLKEM1024}, CipherSuites: []uint16{tls.TLS_AES_128_GCM_SHA256}})
	if err != nil {
		t.Fatal("pq-strict rejected an AES-128 session", err)
	}
	if state.CurveID != tls.MLKEM1024 || state.CipherSuite != tls.TLS_AES_128_GCM_SHA256 {
		t.Fatal(state.CurveID, tls.CipherSuiteName(state.CipherSuite))
	}
	if testutil.ToFloat64(observer.weak.WithLabelValues("weak_suite")) != 1 || !strings.Contains(logs.String(), "reason=weak_suite") {
		t.Fatal("weak_suite not counted or logged", logs.String())
	}
	observer, _ = newTestObserver(t, PQPolicy{})
	if _, err := pqHandshake(t, observer, tls.VersionTLS13, &tls.Config{MinVersion: tls.VersionTLS13}); err != nil || testutil.ToFloat64(observer.weak.WithLabelValues("weak_suite")) != 0 {
		t.Fatal("weak_suite counted without a profile", err)
	}
	observer, _ = newTestObserver(t, PQPolicy{Profile: TLSProfileStrict})
	observer.Observe(tls.ConnectionState{Version: tls.VersionTLS13, CurveID: tls.MLKEM1024, CipherSuite: tls.TLS_AES_256_GCM_SHA384}, ListenerKafka)
	if testutil.ToFloat64(observer.weak.WithLabelValues("weak_suite")) != 0 {
		t.Fatal("AES-256 counted as weak")
	}
}

func TestOldTLSWarns(t *testing.T) {
	observer, logs := newTestObserver(t, PQPolicy{})
	state, err := pqHandshake(t, observer, tls.VersionTLS12, &tls.Config{MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12})
	if err != nil || state.Version != tls.VersionTLS12 {
		t.Fatal(err)
	}
	if testutil.ToFloat64(observer.weak.WithLabelValues("old_tls")) != 1 || testutil.ToFloat64(observer.weak.WithLabelValues("classical_kex")) != 1 || !strings.Contains(logs.String(), "reason=old_tls") {
		t.Fatal("old_tls not counted or logged", logs.String())
	}
}

func mldsaCertificate(t *testing.T) *x509.Certificate {
	t.Helper()
	key, err := mldsa.GenerateKey(mldsa.MLDSA87())
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "mldsa"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.PublicKey(), key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func signedCertificate(t *testing.T, serial int64, cn string, pub, parentKey any, parent *x509.Certificate) *x509.Certificate {
	t.Helper()
	template := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: cn}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour)}
	if parent == nil {
		parent = template
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, pub, parentKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func TestClassicalCertificateWarnsOncePerCertificate(t *testing.T) {
	observer, logs := newTestObserver(t, PQPolicy{Profile: TLSProfileHybridCNSA})
	cert, _, err := selfTestCertificate()
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		observer.CheckServerCertificates([]tls.Certificate{cert, {}}, ListenerKafka)
	}
	if testutil.ToFloat64(observer.weak.WithLabelValues("classical_cert")) != 1 {
		t.Fatal("classical_cert not counted once")
	}
	if !strings.Contains(logs.String(), ClassicalCertNotice) || strings.Count(logs.String(), "reason=classical_cert") != 1 {
		t.Fatal("classical certificate warning", logs.String())
	}
	observer.Observe(tls.ConnectionState{Version: tls.VersionTLS13, CurveID: tls.SecP384r1MLKEM1024, CipherSuite: tls.TLS_AES_256_GCM_SHA384, PeerCertificates: []*x509.Certificate{cert.Leaf}}, ListenerKafka)
	if testutil.ToFloat64(observer.weak.WithLabelValues("classical_cert")) != 2 {
		t.Fatal("peer certificate should be counted without sharing the server dedup set")
	}
	mldsaLeaf := mldsaCertificate(t)
	if !IsMLDSA(mldsaLeaf) {
		t.Fatal("ML-DSA certificate not detected")
	}
	observer.CheckServerCertificates([]tls.Certificate{{Leaf: mldsaLeaf}}, ListenerKafka)
	if testutil.ToFloat64(observer.weak.WithLabelValues("classical_cert")) != 2 {
		t.Fatal("ML-DSA certificate counted as classical")
	}
}

func TestMLDSALooksAtPublicKey(t *testing.T) {
	mldsaKey, err := mldsa.GenerateKey(mldsa.MLDSA87())
	if err != nil {
		t.Fatal(err)
	}
	classicalKey, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	mldsaCA := signedCertificate(t, 1, "mldsa-ca", mldsaKey.PublicKey(), mldsaKey, nil)
	classicalCA := signedCertificate(t, 2, "classical-ca", classicalKey.Public(), classicalKey, nil)
	mldsaLeafClassicalIssuer := signedCertificate(t, 3, "mldsa-leaf", mldsaKey.PublicKey(), classicalKey, classicalCA)
	classicalLeafMLDSAIssuer := signedCertificate(t, 4, "classical-leaf", classicalKey.Public(), mldsaKey, mldsaCA)
	if IsMLDSA(nil) || isMLDSASignature(nil) || isMLDSASignature(classicalCA) {
		t.Fatal("nil or classical issuer treated as ML-DSA")
	}
	if !IsMLDSA(mldsaLeafClassicalIssuer) {
		t.Fatal("ML-DSA leaf signed by a classical CA treated as classical")
	}
	if IsMLDSA(classicalLeafMLDSAIssuer) {
		t.Fatal("classical leaf signed by an ML-DSA CA treated as ML-DSA")
	}
	observer, logs := newTestObserver(t, PQPolicy{Profile: TLSProfileHybridCNSA})
	observer.checkCertificate(mldsaLeafClassicalIssuer, "server", ListenerKafka)
	if testutil.ToFloat64(observer.weak.WithLabelValues("classical_cert")) != 0 {
		t.Fatal("ML-DSA leaf counted as classical_cert")
	}
	if !strings.Contains(logs.String(), "classical_issuer_signature") {
		t.Fatal("missing classical issuer signature log", logs.String())
	}
	observer.checkCertificate(classicalLeafMLDSAIssuer, "server", ListenerKafka)
	if testutil.ToFloat64(observer.weak.WithLabelValues("classical_cert")) != 1 {
		t.Fatal("classical leaf with an ML-DSA issuer not counted")
	}
}

func TestServerCertificateStillReportedAfterPeerHandshakes(t *testing.T) {
	observer, _ := newTestObserver(t, PQPolicy{})
	peer, _, err := selfTestCertificate()
	if err != nil {
		t.Fatal(err)
	}
	for range 8 {
		observer.checkCertificate(peer.Leaf, "peer", ListenerKafka)
	}
	if testutil.ToFloat64(observer.weak.WithLabelValues("classical_cert")) != 8 {
		t.Fatal("peer certificates should be counted on every check")
	}
	server, _, err := selfTestCertificate()
	if err != nil {
		t.Fatal(err)
	}
	observer.CheckServerCertificates([]tls.Certificate{server}, ListenerKafka)
	if testutil.ToFloat64(observer.weak.WithLabelValues("classical_cert")) != 9 {
		t.Fatal("server certificate skipped after peer certificates")
	}
	observer.CheckServerCertificates([]tls.Certificate{server}, ListenerKafka)
	if testutil.ToFloat64(observer.weak.WithLabelValues("classical_cert")) != 9 {
		t.Fatal("server certificate counted twice")
	}
}

func TestTLSLogsAreRateLimited(t *testing.T) {
	observer, logs := newTestObserver(t, PQPolicy{})
	now := time.Unix(0, 0)
	observer.limiter.now = func() time.Time { return now }
	state := tls.ConnectionState{Version: tls.VersionTLS12, CurveID: tls.X25519, CipherSuite: tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256}
	for range 5 {
		observer.Observe(state, ListenerLFSHTTP)
	}
	if strings.Count(logs.String(), "reason=old_tls") != 1 || testutil.ToFloat64(observer.weak.WithLabelValues("old_tls")) != 5 {
		t.Fatal("logs not rate limited or metrics not counted", logs.String())
	}
	now = now.Add(time.Hour)
	observer.Observe(state, ListenerLFSHTTP)
	if strings.Count(logs.String(), "reason=old_tls") != 2 || !strings.Contains(logs.String(), "suppressed=4") {
		t.Fatal("suppressed count not reported", logs.String())
	}
}

func TestTLSObserverStartupLog(t *testing.T) {
	observer, logs := newTestObserver(t, PQPolicy{Profile: TLSProfileStrict})
	observer.LogStartup()
	if !strings.Contains(logs.String(), StrictSuiteNotice) || observer.Policy().Profile != TLSProfileStrict || len(observer.Collectors()) != 3 {
		t.Fatal("pq-strict startup warning missing", logs.String())
	}
	observer, logs = newTestObserver(t, PQPolicy{Profile: TLSProfileHybridCNSA})
	observer.LogStartup()
	if strings.Contains(logs.String(), StrictSuiteNotice) {
		t.Fatal("hybrid-cnsa logged the pq-strict notice")
	}
}

func TestKeepAliveConnectionIsObservedOnce(t *testing.T) {
	observer, _ := newTestObserver(t, PQPolicy{Profile: TLSProfileStrict})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") }))
	server.TLS = &tls.Config{}
	observer.Configure(server.TLS, ListenerLFSHTTP)
	server.StartTLS()
	defer server.Close()
	client := server.Client()
	transport := client.Transport.(*http.Transport)
	transport.TLSClientConfig.CurvePreferences = []tls.CurveID{tls.MLKEM1024}
	for range 3 {
		resp, err := client.Get(server.URL)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	if testutil.ToFloat64(observer.handshakes.WithLabelValues("MLKEM1024")) != 1 {
		t.Fatal("keep-alive connection observed more than once")
	}
	client.CloseIdleConnections()
}

func TestHTTPHandshakeIsObservedWithoutARequest(t *testing.T) {
	observer, _ := newTestObserver(t, PQPolicy{Profile: TLSProfileStrict})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.TLS = &tls.Config{}
	observer.Configure(server.TLS, ListenerLFSHTTP)
	server.StartTLS()
	defer server.Close()
	clientConfig := &tls.Config{RootCAs: x509.NewCertPool(), InsecureSkipVerify: true, MinVersion: tls.VersionTLS13, CurvePreferences: []tls.CurveID{tls.MLKEM1024}}
	conn, err := tls.Dial("tcp", server.Listener.Addr().String(), clientConfig)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Handshake(); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	for deadline := time.Now().Add(2 * time.Second); testutil.ToFloat64(observer.handshakes.WithLabelValues("MLKEM1024")) == 0 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	if testutil.ToFloat64(observer.handshakes.WithLabelValues("MLKEM1024")) != 1 {
		t.Fatal("TLS handshake without an HTTP request was not counted")
	}
}

func TestPQSelfTest(t *testing.T) {
	for _, policy := range []PQPolicy{{}, {RequirePQ: true}, {Profile: TLSProfileHybridCNSA}, {Profile: TLSProfileStrict, RequirePQ: true}} {
		if err := policy.SelfTest(context.Background()); err != nil {
			t.Fatal(policy, err)
		}
	}
	cert, _, err := selfTestCertificate()
	if err != nil {
		t.Fatal(err)
	}
	server := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13, CurvePreferences: []tls.CurveID{tls.MLKEM1024}}
	if _, err := selfTestHandshake(context.Background(), server, &tls.Config{InsecureSkipVerify: true, CurvePreferences: []tls.CurveID{tls.X25519}}); err == nil {
		t.Fatal("mismatched self test handshake succeeded")
	}
}

func TestRequirePQVerifyConnection(t *testing.T) {
	observer, _ := newTestObserver(t, PQPolicy{RequirePQ: true})
	config := &tls.Config{}
	observer.Configure(config, ListenerLFSHTTP)
	if err := config.VerifyConnection(tls.ConnectionState{CurveID: tls.X25519}); err == nil {
		t.Fatal("classical negotiated group accepted")
	}
	if err := config.VerifyConnection(tls.ConnectionState{CurveID: tls.X25519MLKEM768}); err != nil {
		t.Fatal(err)
	}
	if testutil.ToFloat64(observer.rejected.WithLabelValues("classical_fallback")) != 1 {
		t.Fatal("negotiated classical group not counted")
	}
	p := newTestPKI(t)
	options := p.options
	options.Observer = observer
	a, _, _ := p.certificate(t, "spiffe://test/a", false, false)
	if principal, err := p.authenticate(t, &a, options, nil); err != nil || principal != "service-a" {
		t.Fatal("mTLS principal mapping lost with require PQ on", principal, err)
	}
	unmapped, _, _ := p.certificate(t, "spiffe://test/unknown", false, false)
	if _, err := p.authenticate(t, &unmapped, options, nil); err == nil {
		t.Fatal("unmapped identity accepted with require PQ on")
	}
}

func TestPQSelfTestFailures(t *testing.T) {
	failure := errors.New("injected")
	restore := func() {
		generate, sign, parse, handshaker := selfTestGenerateKey, selfTestSign, selfTestParse, selfTestHandshaker
		t.Cleanup(func() {
			selfTestGenerateKey, selfTestSign, selfTestParse, selfTestHandshaker = generate, sign, parse, handshaker
		})
	}
	restore()
	policy := PQPolicy{Profile: TLSProfileStrict, RequirePQ: true}

	selfTestGenerateKey = func() (*ecdsa.PrivateKey, error) { return nil, failure }
	if err := policy.SelfTest(context.Background()); !errors.Is(err, failure) {
		t.Fatal("key generation failure not reported", err)
	}
	selfTestGenerateKey = func() (*ecdsa.PrivateKey, error) { return ecdsa.GenerateKey(elliptic.P384(), rand.Reader) }

	selfTestSign = func(_, _ *x509.Certificate, _, _ any) ([]byte, error) { return nil, failure }
	if _, _, err := selfTestCertificate(); !errors.Is(err, failure) {
		t.Fatal("certificate signing failure not reported", err)
	}
	selfTestSign = func(_, _ *x509.Certificate, _, _ any) ([]byte, error) { return []byte("not a certificate"), nil }
	if _, _, err := selfTestCertificate(); err == nil {
		t.Fatal("unparsable certificate accepted")
	}
	selfTestSign = func(template, parent *x509.Certificate, pub, priv any) ([]byte, error) {
		return x509.CreateCertificate(rand.Reader, template, parent, pub, priv)
	}

	selfTestParse = func([]byte) (*x509.Certificate, error) { return nil, failure }
	if _, _, err := selfTestCertificate(); !errors.Is(err, failure) {
		t.Fatal("certificate parse failure not reported", err)
	}
	selfTestParse = x509.ParseCertificate

	selfTestHandshaker = func(context.Context, *tls.Config, *tls.Config) (tls.ConnectionState, error) {
		return tls.ConnectionState{}, failure
	}
	if err := policy.SelfTest(context.Background()); !errors.Is(err, failure) || !strings.Contains(err.Error(), "self test failed") {
		t.Fatal("handshake failure not reported", err)
	}
	selfTestHandshaker = func(context.Context, *tls.Config, *tls.Config) (tls.ConnectionState, error) {
		return tls.ConnectionState{CurveID: tls.X25519}, nil
	}
	if err := policy.SelfTest(context.Background()); err == nil || !strings.Contains(err.Error(), "does not accept") {
		t.Fatal("classical negotiation accepted", err)
	}
}

func TestPQPolicyStrengthOrder(t *testing.T) {
	none, hybrid, strict := PQPolicy{}, PQPolicy{Profile: TLSProfileHybridCNSA}, PQPolicy{Profile: TLSProfileStrict}
	if none.Strength() != 0 || hybrid.Strength() != 1 || strict.Strength() != 2 {
		t.Fatal(none.Strength(), hybrid.Strength(), strict.Strength())
	}
	required := PQPolicy{Profile: TLSProfileStrict, RequirePQ: true}
	for _, tc := range []struct {
		next, current PQPolicy
		weaker        bool
	}{
		{hybrid, strict, true},
		{none, strict, true},
		{none, hybrid, true},
		{PQPolicy{RequirePQ: true}, strict, true},
		{strict, required, true},
		{PQPolicy{Profile: TLSProfileHybridCNSA, RequirePQ: true}, required, true},
		{strict, strict, false},
		{required, strict, false},
		{strict, hybrid, false},
		{hybrid, none, false},
		{PQPolicy{RequirePQ: true}, none, false},
	} {
		if got := tc.next.WeakerThan(tc.current); got != tc.weaker {
			t.Fatalf("%+v weaker than %+v: got %t", tc.next, tc.current, got)
		}
	}
}
