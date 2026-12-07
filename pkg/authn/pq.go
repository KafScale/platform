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
	"container/list"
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
var ErrTLSVersionRejected = errors.New("TLS version rejected by the listener")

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
	rejecting    bool
	policy       PQPolicy
	logger       *slog.Logger
	handshakes   *prometheus.CounterVec
	weak         *prometheus.CounterVec
	rejected     *prometheus.CounterVec
	limiter      *logLimiter
	mu           sync.Mutex
	serverCerts  map[[sha256.Size]byte]struct{}
	pending      map[string]tlsRejection
	clients      map[string]WeakTLSClient
	clientOrder  *list.List
	clientIndex  map[string]*list.Element
	noiseOrder   *list.List
	noiseIndex   map[string]*list.Element
	pendingOrder *list.List
	pendingIndex map[string]*list.Element
	now          func() time.Time
}

type tlsRejection struct {
	seen time.Time
	err  error
}

func NewTLSObserver(policy PQPolicy, logger *slog.Logger, interval time.Duration, guardEnabled ...bool) *TLSObserver {
	return &TLSObserver{
		policy:      policy,
		rejecting:   len(guardEnabled) > 0 && guardEnabled[0] && policy.Profile == TLSProfileStrict,
		clients:     map[string]WeakTLSClient{},
		clientOrder: list.New(), clientIndex: map[string]*list.Element{}, noiseOrder: list.New(), noiseIndex: map[string]*list.Element{}, pendingOrder: list.New(), pendingIndex: map[string]*list.Element{},
		logger:      logger,
		handshakes:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kafscale_proxy_tls_handshakes_total", Help: "Proxy TLS handshakes by negotiated key exchange group."}, []string{"group"}),
		weak:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kafscale_proxy_tls_weak_total", Help: "Accepted proxy TLS sessions or certificates with weaker cryptography, by reason."}, []string{"reason"}),
		rejected:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kafscale_proxy_tls_rejected_total", Help: "Proxy TLS handshakes rejected by the listener TLS version requirement or post-quantum policy, by reason."}, []string{"reason"}),
		limiter:     &logLimiter{interval: interval, now: time.Now, last: map[string]time.Time{}, suppressed: map[string]int{}},
		serverCerts: map[[sha256.Size]byte]struct{}{},
		pending:     map[string]tlsRejection{},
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
		groups := o.policy.Groups()
		for _, group := range append(slices.Clone(pqGroups), tls.X25519, tls.CurveP256, tls.CurveP384, tls.CurveP521) {
			if !slices.Contains(groups, group) {
				groups = append(groups, group)
			}
		}
		config.CurvePreferences = groups
	}
	getConfig, verify := config.GetConfigForClient, config.VerifyConnection
	configure := func(c *tls.Config, remote, groups string, strictReady bool, verify func(tls.ConnectionState) error) {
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
			o.observeClientReadiness(state, listener, remote, groups, strictReady)
			return nil
		}
	}
	configure(config, "", "", true, verify)
	config.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		remote, groups := remoteAddr(hello.Conn), clientGroupSummary(hello.SupportedCurves)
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
		if c.MinVersion >= tls.VersionTLS13 && !slices.Contains(hello.SupportedVersions, tls.VersionTLS13) {
			o.recordRejectedClient(listener, remote, "old_tls", groups, ErrTLSVersionRejected, "proxy TLS handshake rejected by the listener TLS version requirement")
			// Let crypto/tls send protocol_version rather than the internal_error
			// alert that returning a callback error would produce.
			return c, nil
		}
		if o.rejecting && !slices.ContainsFunc(hello.SupportedCurves, o.policy.Accepts) {
			_ = o.reject(listener, remote, slices.ContainsFunc(hello.SupportedCurves, IsPQGroup), groups)
			return c, nil
		}
		configure(c, remote, groups, slices.Contains(hello.SupportedVersions, tls.VersionTLS13) && slices.Contains(hello.SupportedCurves, tls.MLKEM1024), connectionVerify)
		return c, nil
	}
}

func (o *TLSObserver) reject(listener, remote string, pq bool, groups string) error {
	reason := "classical_fallback"
	if pq {
		reason = "profile_mismatch"
	}
	o.recordRejectedClient(listener, remote, reason, groups, ErrKeyExchangeRejected, "proxy TLS handshake rejected by the post-quantum policy")
	return fmt.Errorf("%w (%s)", ErrKeyExchangeRejected, reason)
}

func (o *TLSObserver) recordRejectedClient(listener, remote, reason, groups string, rejection error, message string) {
	o.rejected.WithLabelValues(reason).Inc()
	o.recordClient(remote, "", listener, reason, groups, true)
	if remote != "" {
		o.mu.Lock()
		o.recordRejection(remote, rejection)
		o.mu.Unlock()
	}
	o.log(slog.LevelWarn, "reject:"+listener+":"+clientIP(remote)+":"+reason, message, "listener", listener, "reason", reason, "remote_addr", remote, "client_groups", groups, "profile", o.policy.Profile, "require_pq", o.policy.RequirePQ)
}

func (o *TLSObserver) recordRejection(remote string, rejection error) {
	now := o.now()
	for e := o.pendingOrder.Front(); e != nil && now.Sub(o.pending[e.Value.(string)].seen) >= pendingRejectionTTL; e = o.pendingOrder.Front() {
		o.removePending(e.Value.(string))
	}
	if e := o.pendingIndex[remote]; e != nil {
		o.pendingOrder.MoveToBack(e)
	} else {
		if len(o.pending) >= maxPendingRejections {
			o.removePending(o.pendingOrder.Front().Value.(string))
		}
		o.pendingIndex[remote] = o.pendingOrder.PushBack(remote)
	}
	o.pending[remote] = tlsRejection{seen: now, err: rejection}
}

func (o *TLSObserver) removePending(remote string) {
	if e := o.pendingIndex[remote]; e != nil {
		o.pendingOrder.Remove(e)
	}
	delete(o.pendingIndex, remote)
	delete(o.pending, remote)
}

func (o *TLSObserver) ConsumeRejection(remote string) bool {
	return o.consumeRejection(remote) != nil
}

func (o *TLSObserver) consumeRejection(remote string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	seen, ok := o.pending[remote]
	o.removePending(remote)
	if ok && o.now().Sub(seen.seen) < pendingRejectionTTL {
		return seen.err
	}
	return nil
}

func clientGroupSummary(groups []tls.CurveID) string {
	summary := fmt.Sprint(groups[:min(len(groups), 128)])
	return strings.Clone(summary[:min(len(summary), 2048)])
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
	o.observeClientReadiness(state, listener, remote, groups, state.Version >= tls.VersionTLS13 && state.CurveID == tls.MLKEM1024)
}

func (o *TLSObserver) observeClientReadiness(state tls.ConnectionState, listener, remote, groups string, strictReady bool) {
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
	if !strictReady {
		warn("not_strict_ready", "the client did not offer both TLS 1.3 and ML-KEM-1024")
	}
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

func (o *TLSObserver) log(level slog.Level, key, msg string, attrs ...any) {
	var allowed bool
	var suppressed int
	if level >= slog.LevelWarn {
		reason := strings.SplitN(key, ":", 2)[0]
		for i := 0; i+1 < len(attrs); i += 2 {
			if attrs[i] == "reason" {
				reason, _ = attrs[i+1].(string)
				break
			}
		}
		allowed, suppressed = o.limiter.allowWarning(key, reason)
	} else {
		allowed, suppressed = o.limiter.allow(key)
	}
	if !allowed {
		return
	}
	if suppressed > 0 {
		attrs = append(attrs, "suppressed", suppressed)
	}
	o.logger.Log(context.Background(), level, msg, attrs...)
}

const maxWarningsPerReason = 64

type warningBudget struct {
	at                time.Time
	count, suppressed int
}

type logLimiter struct {
	mu         sync.Mutex
	interval   time.Duration
	now        func() time.Time
	last       map[string]time.Time
	suppressed map[string]int
	budgets    map[string]warningBudget
	sweepAt    time.Time
}

func (l *logLimiter) allow(key string) (bool, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.allowLocked(key, "")
}

func (l *logLimiter) allowWarning(key, reason string) (bool, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.allowLocked(key, reason)
}

func (l *logLimiter) allowLocked(key, reason string) (bool, int) {
	now := l.now()
	total := l.suppressed[key]
	if l.sweepAt.IsZero() || now.Sub(l.sweepAt) >= l.interval {
		for k, at := range l.last {
			if now.Sub(at) >= l.interval {
				delete(l.last, k)
				delete(l.suppressed, k)
			}
		}
		l.sweepAt = now
	}
	if last, ok := l.last[key]; ok && now.Sub(last) < l.interval {
		l.suppressed[key]++
		return false, 0
	}
	if reason != "" {
		if l.budgets == nil {
			l.budgets = map[string]warningBudget{}
		}
		budget := l.budgets[reason]
		if budget.at.IsZero() || now.Sub(budget.at) >= l.interval {
			budget.at, budget.count = now, 0
		}
		if budget.count >= maxWarningsPerReason {
			budget.suppressed++
			l.budgets[reason] = budget
			return false, 0
		}
		total += budget.suppressed
		budget.suppressed = 0
		budget.count++
		l.budgets[reason] = budget
	}
	if len(l.last) >= 4096 {
		return false, 0
	}
	l.last[key] = now
	delete(l.suppressed, key)
	return true, total
}
