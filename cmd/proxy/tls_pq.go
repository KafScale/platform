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
	"errors"
	"log"
	"log/slog"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const tlsLogInterval = time.Minute

func lfsHTTPEnabled() bool {
	return envBoolDefault("KAFSCALE_PROXY_LFS_ENABLED", false) && strings.TrimSpace(os.Getenv("KAFSCALE_LFS_PROXY_HTTP_ADDR")) != ""
}

func lfsHTTPTLSEnabled() bool {
	return lfsHTTPEnabled() && lfsEnvBoolDefault("KAFSCALE_LFS_PROXY_HTTP_TLS_ENABLED", false)
}

func loadProxyTLSObserver(ctx context.Context, logger *slog.Logger, security *proxySecurity) (*authn.TLSObserver, error) {
	policy, err := authn.LoadPQPolicy()
	if err != nil {
		return nil, err
	}
	kafkaTLS := security != nil && security.tls.CertFile != ""
	if policy.Enforced() {
		switch {
		case !kafkaTLS:
			return nil, errors.New(authn.TLSProfileEnv + " or " + authn.TLSRequirePQEnv + " is set, but the Kafka listener has no TLS certificate")
		case lfsHTTPEnabled() && !lfsHTTPTLSEnabled():
			return nil, errors.New(authn.TLSProfileEnv + " or " + authn.TLSRequirePQEnv + " is set, but the LFS HTTP listener has no TLS certificate")
		}
	}
	if err := policy.SelfTest(ctx); err != nil {
		return nil, err
	}
	observer := authn.NewTLSObserver(policy, logger, tlsLogInterval, os.Getenv(authn.TLSGuardEnv) == "true")
	if !kafkaTLS && !lfsHTTPTLSEnabled() {
		return observer, nil
	}
	observer.LogStartup()
	if kafkaTLS {
		config, _, err := security.tls.Config()
		if err != nil {
			return nil, err
		}
		observer.CheckServerCertificates(config.Certificates, authn.ListenerKafka)
		security.tls.Observer = observer
	}
	if security != nil {
		security.registry.MustRegister(observer.Collectors()...)
	}
	return observer, nil
}

func mustLoadProxyTLSObserver(ctx context.Context, logger *slog.Logger, security *proxySecurity, exit func(int)) *authn.TLSObserver {
	observer, err := loadProxyTLSObserver(ctx, logger, security)
	if err != nil {
		logger.Error("proxy TLS post-quantum policy invalid", "error", err)
		exit(1)
	}
	return observer
}

func startLFSHTTPServer(ctx context.Context, m *lfsModule, addr string, observer *authn.TLSObserver, logger *slog.Logger, exit func(int)) {
	m.tlsObserver = observer
	if err := m.configureHTTPTLSObserver(); err != nil {
		logger.Error("lfs http server setup failed", "error", err)
		exit(1)
		return
	}
	m.startHTTPServer(ctx, addr)
}

func (p *proxy) metricsHandler() http.Handler {
	if p.security != nil {
		return p.security.metricsHandler()
	}
	if p.tlsObserver != nil && lfsHTTPTLSEnabled() {
		return tlsObserverMetricsHandler(p.tlsObserver)
	}
	return nil
}

func tlsObserverMetricsHandler(observer *authn.TLSObserver) http.Handler {
	registry := prometheus.NewRegistry()
	registry.MustRegister(observer.Collectors()...)
	return promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
}

func (m *lfsModule) configureHTTPTLSObserver() error {
	if m.tlsObserver == nil || m.httpTLSConfig == nil {
		return nil
	}
	cert, err := tls.LoadX509KeyPair(m.httpTLSCertFile, m.httpTLSKeyFile)
	if err != nil {
		return err
	}
	// The observer returns per-client clones of this config. Keep the
	// certificate here; net/http loads its copy into a separate clone.
	m.httpTLSConfig.Certificates = []tls.Certificate{cert}
	m.tlsObserver.CheckServerCertificates([]tls.Certificate{cert}, authn.ListenerLFSHTTP)
	m.tlsObserver.Configure(m.httpTLSConfig, authn.ListenerLFSHTTP)
	return nil
}

const httpHandshakeErrorPrefix = "http: TLS handshake error from "

type httpErrorLogWriter struct {
	observer *authn.TLSObserver
	logger   *slog.Logger
}

func (w httpErrorLogWriter) Write(line []byte) (int, error) {
	rest, handshake := strings.CutPrefix(string(line), httpHandshakeErrorPrefix)
	if !handshake {
		w.logger.Warn("lfs http connection error", "reason", "other")
		return len(line), nil
	}
	remote := ""
	if candidate, _, found := strings.Cut(rest, ": "); found {
		if addr, err := netip.ParseAddrPort(strings.NewReplacer("\r", "", "\n", "").Replace(candidate)); err == nil {
			remote = addr.String()
		}
	}
	if remote != "" && w.observer != nil && w.observer.ConsumeRejection(remote) {
		return len(line), nil
	}
	w.logger.Warn("lfs http connection error", "reason", "tls_handshake", "remote_addr", remote)
	return len(line), nil
}

func lfsHTTPErrorLog(observer *authn.TLSObserver, logger *slog.Logger) *log.Logger {
	return log.New(httpErrorLogWriter{observer: observer, logger: logger}, "", 0)
}
