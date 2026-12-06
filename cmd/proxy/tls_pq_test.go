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
	"crypto/tls"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	"github.com/prometheus/client_golang/prometheus"
)

func clearProxyTLSEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{authn.TLSGuardEnv, authn.TLSProfileEnv, authn.TLSRequirePQEnv, "KAFSCALE_PROXY_LFS_ENABLED", "KAFSCALE_LFS_PROXY_HTTP_ADDR", "KAFSCALE_LFS_PROXY_HTTP_TLS_ENABLED", "KAFSCALE_PROXY_TLS_CERT_FILE", "KAFSCALE_PROXY_TLS_KEY_FILE", "KAFSCALE_PROXY_TLS_CLIENT_CA_FILE", "KAFSCALE_PROXY_TLS_PRINCIPALS_FILE", "KAFSCALE_PROXY_IDENTITY_KEY_FILE"} {
		t.Setenv(k, "")
	}
}

func TestProxyTLSPolicyFailsClosed(t *testing.T) {
	clearProxyTLSEnv(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx := context.Background()
	observer, err := loadProxyTLSObserver(ctx, logger, nil)
	if err != nil || observer.Policy().Enforced() {
		t.Fatal("default policy", err)
	}
	for _, tc := range []struct{ profile, require string }{{"cnsa2", ""}, {"", "maybe"}, {authn.TLSProfileStrict, ""}, {"", "true"}} {
		t.Setenv(authn.TLSProfileEnv, tc.profile)
		t.Setenv(authn.TLSRequirePQEnv, tc.require)
		if _, err := loadProxyTLSObserver(ctx, logger, nil); err == nil {
			t.Fatal("proxy started with", tc)
		}
	}
	p := newTestPKI(t)
	proxySecurityEnv(t, p)
	security, err := loadProxySecurity()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(authn.TLSRequirePQEnv, "")
	t.Setenv(authn.TLSProfileEnv, authn.TLSProfileStrict)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := loadProxyTLSObserver(canceled, logger, security); err == nil {
		t.Fatal("proxy started without a passing self test")
	}
	t.Setenv("KAFSCALE_PROXY_LFS_ENABLED", "true")
	t.Setenv("KAFSCALE_LFS_PROXY_HTTP_ADDR", ":0")
	t.Setenv("KAFSCALE_LFS_PROXY_HTTP_TLS_ENABLED", "")
	if _, err := loadProxyTLSObserver(ctx, logger, security); err == nil || !strings.Contains(err.Error(), "LFS HTTP listener has no TLS") {
		t.Fatal("policy accepted with plaintext LFS HTTP", err)
	}
	t.Setenv("KAFSCALE_LFS_PROXY_HTTP_ADDR", "")
	observer, err = loadProxyTLSObserver(ctx, logger, security)
	if err != nil || observer.Policy().Profile != authn.TLSProfileStrict {
		t.Fatal("Kafka TLS listener", err)
	}
	t.Setenv("KAFSCALE_LFS_PROXY_HTTP_ADDR", ":0")
	t.Setenv("KAFSCALE_LFS_PROXY_HTTP_TLS_ENABLED", "true")
	if _, err := loadProxyTLSObserver(ctx, logger, nil); err == nil || !strings.Contains(err.Error(), "Kafka listener has no TLS") {
		t.Fatal("policy accepted with plaintext Kafka", err)
	}
}

func TestProxyTLSObserverOnKafkaListener(t *testing.T) {
	clearProxyTLSEnv(t)
	p := newTestPKI(t)
	proxySecurityEnv(t, p)
	t.Setenv(authn.TLSProfileEnv, authn.TLSProfileHybridCNSA)
	security, err := loadProxySecurity()
	if err != nil {
		t.Fatal(err)
	}
	logs := &strings.Builder{}
	observer, err := loadProxyTLSObserver(context.Background(), slog.New(slog.NewTextHandler(logs, nil)), security)
	if err != nil {
		t.Fatal(err)
	}
	if security.tls.Observer != observer || !strings.Contains(logs.String(), authn.ClassicalCertNotice) {
		t.Fatal("observer not attached or classical certificate not reported", logs.String())
	}
	observer.Observe(tls.ConnectionState{Version: tls.VersionTLS13, CurveID: tls.SecP384r1MLKEM1024, CipherSuite: tls.TLS_AES_128_GCM_SHA256}, authn.ListenerKafka)
	recorder := httptest.NewRecorder()
	security.metricsHandler().ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{`kafscale_proxy_tls_handshakes_total{group="SecP384r1MLKEM1024"} 1`, `kafscale_proxy_tls_weak_total{reason="weak_suite"} 1`, `kafscale_proxy_tls_weak_total{reason="classical_cert"} 1`} {
		if !strings.Contains(recorder.Body.String(), want) {
			t.Fatal("missing metric", want, recorder.Body.String())
		}
	}
	security.tls.CertFile = "/missing"
	if _, err := loadProxyTLSObserver(context.Background(), slog.New(slog.NewTextHandler(io.Discard, nil)), security); err == nil {
		t.Fatal("unreadable certificate accepted")
	}
}

func TestLFSHTTPTLSObserver(t *testing.T) {
	p := newTestPKI(t)
	observer := authn.NewTLSObserver(authn.PQPolicy{Profile: authn.TLSProfileStrict}, slog.New(slog.NewTextHandler(io.Discard, nil)), tlsLogInterval, true)
	m := &lfsModule{}
	if err := m.configureHTTPTLSObserver(); err != nil {
		t.Fatal("observer configured without TLS", err)
	}
	m.tlsObserver = observer
	m.httpTLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	m.httpTLSCertFile, m.httpTLSKeyFile = "/missing", "/missing"
	if err := m.configureHTTPTLSObserver(); err == nil {
		t.Fatal("missing LFS certificate accepted")
	}
	m.httpTLSCertFile, m.httpTLSKeyFile = p.options.CertFile, p.options.KeyFile
	if err := m.configureHTTPTLSObserver(); err != nil {
		t.Fatal(err)
	}
	if m.httpTLSConfig.MinVersion != tls.VersionTLS13 || len(m.httpTLSConfig.CurvePreferences) != 1 || m.httpTLSConfig.CurvePreferences[0] != tls.MLKEM1024 {
		t.Fatal("LFS HTTPS listener not configured", m.httpTLSConfig)
	}
	recorder := httptest.NewRecorder()
	tlsObserverMetricsHandler(observer).ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(recorder.Body.String(), `kafscale_proxy_tls_weak_total{reason="classical_cert"} 1`) {
		t.Fatal("LFS certificate not checked", recorder.Body.String())
	}
}

func TestLFSOnlyTLSMetricsReachTheSecurityRegistry(t *testing.T) {
	clearProxyTLSEnv(t)
	t.Setenv("KAFSCALE_PROXY_LFS_ENABLED", "true")
	t.Setenv("KAFSCALE_LFS_PROXY_HTTP_ADDR", ":0")
	t.Setenv("KAFSCALE_LFS_PROXY_HTTP_TLS_ENABLED", "true")
	security := &proxySecurity{registry: prometheus.NewRegistry()}
	observer, err := loadProxyTLSObserver(context.Background(), slog.New(slog.NewTextHandler(io.Discard, nil)), security)
	if err != nil {
		t.Fatal(err)
	}
	observer.Observe(tls.ConnectionState{Version: tls.VersionTLS13, CurveID: tls.X25519MLKEM768, CipherSuite: tls.TLS_AES_256_GCM_SHA384}, authn.ListenerLFSHTTP)
	recorder := httptest.NewRecorder()
	security.metricsHandler().ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(recorder.Body.String(), `kafscale_proxy_tls_handshakes_total{group="X25519MLKEM768"} 1`) {
		t.Fatal("LFS only handshake missing from the security registry", recorder.Body.String())
	}
}

func TestMustLoadProxyTLSObserver(t *testing.T) {
	clearProxyTLSEnv(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var code int
	exit := func(c int) { code = c }
	if observer := mustLoadProxyTLSObserver(context.Background(), logger, nil, exit); observer == nil || code != 0 {
		t.Fatal("valid configuration must load", code)
	}
	t.Setenv(authn.TLSProfileEnv, "unknown")
	mustLoadProxyTLSObserver(context.Background(), logger, nil, exit)
	if code != 1 {
		t.Fatal("invalid policy must exit with 1", code)
	}
}

func TestStartLFSHTTPServer(t *testing.T) {
	p := newTestPKI(t)
	logs := &strings.Builder{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	observer := authn.NewTLSObserver(authn.PQPolicy{Profile: authn.TLSProfileStrict}, logger, tlsLogInterval, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var code int
	broken := &lfsModule{logger: logger, httpTLSConfig: &tls.Config{MinVersion: tls.VersionTLS12}, httpTLSCertFile: "/missing", httpTLSKeyFile: "/missing"}
	startLFSHTTPServer(ctx, broken, "127.0.0.1:0", observer, logger, func(c int) { code = c })
	if code != 1 || broken.tlsObserver != observer || !strings.Contains(logs.String(), "lfs http server setup failed") {
		t.Fatal("certificate failure must exit", code, logs.String())
	}

	code = 0
	served := &lfsModule{logger: logger, httpShutdownTimeout: time.Second, httpTLSConfig: &tls.Config{MinVersion: tls.VersionTLS12}, httpTLSCertFile: p.options.CertFile, httpTLSKeyFile: p.options.KeyFile}
	startLFSHTTPServer(ctx, served, "127.0.0.1:0", observer, logger, func(c int) { code = c })
	if code != 0 || served.httpTLSConfig.MinVersion != tls.VersionTLS13 {
		t.Fatal("server must start with the observer configured", code)
	}
}

func TestProxyMetricsHandler(t *testing.T) {
	clearProxyTLSEnv(t)
	if (&proxy{}).metricsHandler() != nil {
		t.Fatal("no metrics without security or observer")
	}
	observer := authn.NewTLSObserver(authn.PQPolicy{Profile: authn.TLSProfileStrict}, slog.New(slog.NewTextHandler(io.Discard, nil)), tlsLogInterval, true)
	if (&proxy{tlsObserver: observer}).metricsHandler() != nil {
		t.Fatal("observer without LFS TLS must not expose metrics")
	}
	t.Setenv("KAFSCALE_PROXY_LFS_ENABLED", "true")
	t.Setenv("KAFSCALE_LFS_PROXY_HTTP_ADDR", ":0")
	t.Setenv("KAFSCALE_LFS_PROXY_HTTP_TLS_ENABLED", "true")
	if (&proxy{tlsObserver: observer}).metricsHandler() == nil {
		t.Fatal("LFS only TLS must expose observer metrics")
	}
	security := &proxySecurity{registry: prometheus.NewRegistry()}
	if (&proxy{security: security, tlsObserver: observer}).metricsHandler() == nil {
		t.Fatal("security registry must serve metrics")
	}
}
