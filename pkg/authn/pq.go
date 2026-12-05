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
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	TLSGuardEnv          = "KAFSCALE_PROXY_TLS_GUARD"
	TLSProfileEnv        = "KAFSCALE_PROXY_TLS_PROFILE"
	TLSRequirePQEnv      = "KAFSCALE_PROXY_TLS_REQUIRE_PQ"
	TLSProfileHybridCNSA = "hybrid-cnsa"
	TLSProfileStrict     = "pq-strict"
	StrictSuiteNotice    = "AES-256 is not enforced because Go fixes the TLS 1.3 cipher suites, so AES-128 may be negotiated"
	ClassicalCertNotice  = "the certificate is classical, so the server identity is not quantum resistant"
	ListenerKafka        = "kafka"
	ListenerLFSHTTP      = "lfs_http"
	maxPendingRejections = 4096
	pendingRejectionTTL  = 10 * time.Second
)

var ErrKeyExchangeRejected = errors.New("key exchange rejected by the post-quantum policy")

var pqGroups = []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024, tls.MLKEM1024}

type PQPolicy struct {
	Profile   string
	RequirePQ bool
}

func LoadPQPolicy() (PQPolicy, error) {
	return ParsePQPolicy(os.Getenv(TLSProfileEnv), os.Getenv(TLSRequirePQEnv))
}

func ParsePQPolicy(profile, requirePQ string) (PQPolicy, error) {
	var policy PQPolicy
	switch profile = strings.TrimSpace(profile); profile {
	case "", TLSProfileHybridCNSA, TLSProfileStrict:
		policy.Profile = profile
	default:
		return PQPolicy{}, fmt.Errorf("%s must be empty, %s or %s, got %q", TLSProfileEnv, TLSProfileHybridCNSA, TLSProfileStrict, profile)
	}
	switch strings.ToLower(strings.TrimSpace(requirePQ)) {
	case "", "false", "0":
	case "true", "1":
		policy.RequirePQ = true
	default:
		return PQPolicy{}, fmt.Errorf("%s must be true or false, got %q", TLSRequirePQEnv, requirePQ)
	}
	return policy, nil
}

func (p PQPolicy) Strength() int {
	switch p.Profile {
	case TLSProfileStrict:
		return 2
	case TLSProfileHybridCNSA:
		return 1
	}
	return 0
}

func (p PQPolicy) WeakerThan(current PQPolicy) bool {
	return p.Strength() < current.Strength() || (current.RequirePQ && !p.RequirePQ)
}

func (p PQPolicy) Enforced() bool {
	return p.RequirePQ || p.Profile != ""
}

func (p PQPolicy) Groups() []tls.CurveID {
	switch p.Profile {
	case TLSProfileHybridCNSA:
		return []tls.CurveID{tls.SecP384r1MLKEM1024}
	case TLSProfileStrict:
		return []tls.CurveID{tls.MLKEM1024}
	}
	if p.RequirePQ {
		return slices.Clone(pqGroups)
	}
	return nil
}

func (p PQPolicy) Accepts(group tls.CurveID) bool {
	if groups := p.Groups(); groups != nil {
		return slices.Contains(groups, group)
	}
	return true
}

func (p PQPolicy) Apply(config *tls.Config) {
	if groups := p.Groups(); groups != nil {
		config.CurvePreferences = groups
		config.MinVersion = tls.VersionTLS13
	}
}

func IsPQGroup(group tls.CurveID) bool {
	return slices.Contains(pqGroups, group)
}

func GroupName(group tls.CurveID) string {
	if group == 0 {
		return "none"
	}
	return group.String()
}

func IsMLDSA(cert *x509.Certificate) bool {
	return cert != nil && cert.PublicKeyAlgorithm == x509.MLDSA
}

func isMLDSASignature(cert *x509.Certificate) bool {
	if cert == nil {
		return false
	}
	switch cert.SignatureAlgorithm {
	case x509.MLDSA44, x509.MLDSA65, x509.MLDSA87:
		return true
	}
	return false
}

type TLSObserver struct {
	rejecting   bool
	policy      PQPolicy
	logger      *slog.Logger
	handshakes  *prometheus.CounterVec
	weak        *prometheus.CounterVec
	rejected    *prometheus.CounterVec
	limiter     *logLimiter
	mu          sync.Mutex
	serverCerts map[[sha256.Size]byte]struct{}
	pending     map[string]time.Time
	clients     map[string]WeakTLSClient
	now         func() time.Time
}

func NewTLSObserver(policy PQPolicy, logger *slog.Logger, interval time.Duration, guardEnabled ...bool) *TLSObserver {
	return &TLSObserver{
		policy:      policy,
		rejecting:   len(guardEnabled) > 0 && guardEnabled[0] && policy.Profile == TLSProfileStrict,
		clients:     map[string]WeakTLSClient{},
		logger:      logger,
		handshakes:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kafscale_proxy_tls_handshakes_total", Help: "Proxy TLS handshakes by negotiated key exchange group."}, []string{"group"}),
		weak:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kafscale_proxy_tls_weak_total", Help: "Accepted proxy TLS sessions or certificates with weaker cryptography, by reason."}, []string{"reason"}),
		rejected:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kafscale_proxy_tls_rejected_total", Help: "Proxy TLS handshakes rejected by the post-quantum policy, by reason."}, []string{"reason"}),
		limiter:     &logLimiter{interval: interval, now: time.Now, last: map[string]time.Time{}, suppressed: map[string]int{}},
		serverCerts: map[[sha256.Size]byte]struct{}{},
		pending:     map[string]time.Time{},
		now:         time.Now,
	}
}

func (o *TLSObserver) Policy() PQPolicy {
	return o.policy
}

func (o *TLSObserver) Collectors() []prometheus.Collector {
	return []prometheus.Collector{o.handshakes, o.weak, o.rejected}
}

func (o *TLSObserver) LogStartup() {
	o.logger.Info("proxy TLS key exchange policy", "profile", o.policy.Profile, "require_pq", o.policy.RequirePQ, "rejecting", o.rejecting, "groups", fmt.Sprint(o.policy.Groups()))
	if o.policy.Profile == TLSProfileStrict {
		o.logger.Warn("TLS profile "+TLSProfileStrict+": "+StrictSuiteNotice, "profile", o.policy.Profile)
	}
}

func (o *TLSObserver) Configure(config *tls.Config, listener string) {
	if o.rejecting {
		o.policy.Apply(config)
	} else if o.policy.Enforced() {
		// Prefer the configured profile, retaining fallback groups while observing.
		groups := o.policy.Groups()
		for _, group := range append(slices.Clone(pqGroups), tls.X25519, tls.CurveP256, tls.CurveP384, tls.CurveP521) {
			if !slices.Contains(groups, group) {
				groups = append(groups, group)
			}
		}
		config.CurvePreferences = groups
	}
	// Each handshake gets its own closure, preserving the address and offered
	// groups without retaining connections in a process-wide map.
	getConfig, verify := config.GetConfigForClient, config.VerifyConnection
	configure := func(c *tls.Config, remote, groups string, verify func(tls.ConnectionState) error) {
		c.GetConfigForClient = nil
		c.VerifyConnection = func(state tls.ConnectionState) error {
			if o.rejecting && !o.policy.Accepts(state.CurveID) {
				return o.reject(listener, remote, IsPQGroup(state.CurveID), groups)
			}
			if verify != nil {
				if err := verify(state); err != nil {
					return err
				}
			}
			o.observeClient(state, listener, remote, groups)
			return nil
		}
	}
	configure(config, "", "", verify)
	config.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		remote, groups := remoteAddr(hello.Conn), fmt.Sprint(hello.SupportedCurves)
		if o.rejecting && (!slices.Contains(hello.SupportedVersions, tls.VersionTLS13) || !slices.ContainsFunc(hello.SupportedCurves, o.policy.Accepts)) {
			_ = o.reject(listener, remote, slices.ContainsFunc(hello.SupportedCurves, IsPQGroup), groups)
			return nil, nil
		}
		base, connectionVerify := config, verify
		if getConfig != nil {
			selected, err := getConfig(hello)
			if err != nil {
				return nil, err
			}
			if selected != nil {
				base, connectionVerify = selected, selected.VerifyConnection
			}
		}
		c := base.Clone()
		if o.rejecting {
			o.policy.Apply(c)
		}
		configure(c, remote, groups, connectionVerify)
		return c, nil
	}
}

func (o *TLSObserver) reject(listener, remote string, pq bool, groups string) error {
	reason := "classical_fallback"
	if pq {
		reason = "profile_mismatch"
	}
	o.rejected.WithLabelValues(reason).Inc()
	o.recordClient(remote, "", listener, reason, groups, true)
	if remote != "" {
		o.mu.Lock()
		o.recordRejection(remote)
		o.mu.Unlock()
	}
	o.log(slog.LevelWarn, "reject:"+listener+":"+clientIP(remote)+":"+reason, "proxy TLS handshake rejected by the post-quantum policy", "listener", listener, "reason", reason, "remote_addr", remote, "client_groups", groups, "profile", o.policy.Profile, "require_pq", o.policy.RequirePQ)
	return fmt.Errorf("%w (%s)", ErrKeyExchangeRejected, reason)
}

func (o *TLSObserver) recordRejection(remote string) {
	now := o.now()
	o.dropExpiredRejections(now)
	if _, known := o.pending[remote]; !known && len(o.pending) >= maxPendingRejections {
		o.dropOldestRejection()
	}
	o.pending[remote] = now
}

func (o *TLSObserver) dropExpiredRejections(now time.Time) {
	for remote, seen := range o.pending {
		if now.Sub(seen) >= pendingRejectionTTL {
			delete(o.pending, remote)
		}
	}
}

func (o *TLSObserver) dropOldestRejection() {
	var oldest string
	var seen time.Time
	for remote, when := range o.pending {
		if oldest == "" || when.Before(seen) {
			oldest, seen = remote, when
		}
	}
	delete(o.pending, oldest)
}

func (o *TLSObserver) ConsumeRejection(remote string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	seen, ok := o.pending[remote]
	delete(o.pending, remote)
	return ok && o.now().Sub(seen) < pendingRejectionTTL
}

func remoteAddr(conn net.Conn) string {
	if conn == nil || conn.RemoteAddr() == nil {
		return ""
	}
	return conn.RemoteAddr().String()
}

func (o *TLSObserver) Observe(state tls.ConnectionState, listener string) {
	o.observeClient(state, listener, "", "")
}

func (o *TLSObserver) observeClient(state tls.ConnectionState, listener, remote, groups string) {
	subject := ""
	if len(state.PeerCertificates) > 0 {
		subject = state.PeerCertificates[0].Subject.String()
	}
	warn := func(reason, detail string, attrs ...any) {
		o.weak.WithLabelValues(reason).Inc()
		o.recordClient(remote, subject, listener, reason, groups, false)
		o.log(slog.LevelWarn, "weak:"+listener+":"+clientIP(remote)+":"+reason, "weak proxy TLS cryptography", append([]any{"listener", listener, "reason", reason, "remote_addr", remote, "subject", subject, "client_groups", groups, "detail", detail}, attrs...)...)
	}
	group := GroupName(state.CurveID)
	pq := IsPQGroup(state.CurveID)
	o.handshakes.WithLabelValues(group).Inc()
	o.log(slog.LevelInfo, "handshake:"+listener+":"+group, "proxy TLS handshake", "listener", listener, "negotiated_group", group, "pq", pq, "tls_version", tls.VersionName(state.Version), "cipher_suite", tls.CipherSuiteName(state.CipherSuite))
	if !pq {
		warn("classical_kex", "the key exchange group is not an ML-KEM hybrid or ML-KEM", "negotiated_group", group)
	}
	if state.Version < tls.VersionTLS13 {
		warn("old_tls", "the connection uses a TLS version below 1.3", "tls_version", tls.VersionName(state.Version))
	}
	if !strings.Contains(tls.CipherSuiteName(state.CipherSuite), "AES_256") {
		warn("weak_suite", "the cipher suite is not AES-256", "cipher_suite", tls.CipherSuiteName(state.CipherSuite), "profile", o.policy.Profile)
	}
	if len(state.PeerCertificates) > 0 {
		if !IsMLDSA(state.PeerCertificates[0]) {
			warn("classical_cert", "the leaf certificate key is not ML-DSA")
		} else {
			o.checkCertificate(state.PeerCertificates[0], "peer", listener)
		}
	}
}

func (o *TLSObserver) CheckServerCertificates(certs []tls.Certificate, listener string) {
	for _, cert := range certs {
		if cert.Leaf != nil {
			o.checkCertificate(cert.Leaf, "server", listener)
		}
	}
}

func (o *TLSObserver) checkCertificate(leaf *x509.Certificate, role, listener string) {
	if IsMLDSA(leaf) {
		if !isMLDSASignature(leaf) {
			o.log(slog.LevelWarn, "issuer:"+listener+":"+role, "proxy TLS certificate issuer signature is classical", "detail", "classical_issuer_signature", "listener", listener, "role", role, "subject", leaf.Subject.String(), "signature_algorithm", leaf.SignatureAlgorithm.String())
		}
		return
	}
	if role == "peer" {
		o.weak.WithLabelValues("classical_cert").Inc()
		o.log(slog.LevelWarn, "weak:"+listener+":classical_cert:peer", "weak proxy TLS cryptography", "listener", listener, "reason", "classical_cert", "detail", "the leaf certificate key is not ML-DSA", "role", role, "subject", leaf.Subject.String(), "public_key_algorithm", leaf.PublicKeyAlgorithm.String())
		return
	}
	sum := sha256.Sum256(leaf.Raw)
	o.mu.Lock()
	_, seen := o.serverCerts[sum]
	if !seen {
		o.serverCerts[sum] = struct{}{}
	}
	o.mu.Unlock()
	if seen {
		return
	}
	o.weak.WithLabelValues("classical_cert").Inc()
	o.logger.Warn("weak proxy TLS cryptography", "reason", "classical_cert", "detail", "the leaf certificate key is not ML-DSA", "listener", listener, "role", role, "subject", leaf.Subject.String(), "public_key_algorithm", leaf.PublicKeyAlgorithm.String(), "signature_algorithm", leaf.SignatureAlgorithm.String())
	if o.policy.Profile != "" {
		o.logger.Warn("TLS profile "+o.policy.Profile+" is set but "+ClassicalCertNotice, "listener", listener, "subject", leaf.Subject.String(), "public_key_algorithm", leaf.PublicKeyAlgorithm.String())
	}
}

func (o *TLSObserver) warn(listener, reason, detail string, attrs ...any) {
	o.weak.WithLabelValues(reason).Inc()
	o.log(slog.LevelWarn, "weak:"+listener+":"+reason, "weak proxy TLS cryptography", append([]any{"listener", listener, "reason", reason, "detail", detail}, attrs...)...)
}

func (o *TLSObserver) log(level slog.Level, key, msg string, attrs ...any) {
	allowed, suppressed := o.limiter.allow(key)
	if !allowed {
		return
	}
	if suppressed > 0 {
		attrs = append(attrs, "suppressed", suppressed)
	}
	o.logger.Log(context.Background(), level, msg, attrs...)
}

type logLimiter struct {
	mu         sync.Mutex
	interval   time.Duration
	now        func() time.Time
	last       map[string]time.Time
	suppressed map[string]int
}

func (l *logLimiter) allow(key string) (bool, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if last, ok := l.last[key]; ok && now.Sub(last) < l.interval {
		l.suppressed[key]++
		return false, 0
	}
	suppressed := l.suppressed[key]
	if len(l.last) >= 4096 {
		oldest := ""
		var at time.Time
		for k, seen := range l.last {
			if oldest == "" || seen.Before(at) {
				oldest, at = k, seen
			}
		}
		delete(l.last, oldest)
		delete(l.suppressed, oldest)
	}
	l.last[key] = now
	delete(l.suppressed, key)
	return true, suppressed
}
