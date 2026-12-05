// Copyright 2025-2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/KafScale/platform/v2/pkg/authn"
	"github.com/KafScale/platform/v2/pkg/metadata"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
	"golang.org/x/sync/singleflight"
)

const (
	defaultProxyAddr = ":9092"
)

type proxy struct {
	addr                 string
	advertisedHost       string
	advertisedPort       int32
	store                metadata.Store
	backends             []string
	logger               *slog.Logger
	rr                   uint32
	dialTimeout          time.Duration
	responseWriteTimeout time.Duration
	ready                uint32
	started              uint32
	lastHealthy          int64
	cacheTTL             time.Duration
	cacheMu              sync.RWMutex
	cachedBackends       []string
	apiVersions          []kmsg.ApiVersionsResponseApiKey
	router               *metadata.PartitionRouter
	groupRouter          *metadata.GroupRouter
	brokerAddrMu         sync.RWMutex
	brokerAddrs          map[string]string // brokerID -> "host:port"
	topicNamesMu         sync.RWMutex
	topicNames           map[[16]byte]string // topicID -> topic name
	metaFlight           singleflight.Group
	backendRetries       int
	backendBackoff       time.Duration
	// readyzFetchProbe gates /readyz on an actual Fetch round-trip to a
	// backend, not merely on "a backend exists". See fetchProbe.
	readyzFetchProbe  bool
	security          *proxySecurity
	tlsObserver       *authn.TLSObserver
	lfs               *lfsModule // nil when LFS disabled
	createTopicsCache createTopicsVersionCache
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	addr := envOrDefault("KAFSCALE_PROXY_ADDR", defaultProxyAddr)
	healthAddr := strings.TrimSpace(os.Getenv("KAFSCALE_PROXY_HEALTH_ADDR"))
	advertisedHost := strings.TrimSpace(os.Getenv("KAFSCALE_PROXY_ADVERTISED_HOST"))
	advertisedPort := envPort("KAFSCALE_PROXY_ADVERTISED_PORT", portFromAddr(addr, 9092))
	backends := splitCSV(os.Getenv("KAFSCALE_PROXY_BACKENDS"))
	backendBackoff := time.Duration(envInt("KAFSCALE_PROXY_BACKEND_BACKOFF_MS", 500)) * time.Millisecond
	cacheTTL := time.Duration(envInt("KAFSCALE_PROXY_BACKEND_CACHE_TTL_SEC", 60)) * time.Second
	if cacheTTL <= 0 {
		cacheTTL = 60 * time.Second
	}

	security, err := loadProxySecurity()
	if err != nil {
		logger.Error("proxy security configuration invalid", "error", err)
		os.Exit(1)
	}
	if security != nil {
		security.warnSharedIP(logger)
	}
	tlsObserver := mustLoadProxyTLSObserver(ctx, logger, security, os.Exit)
	if advertisedHost == "" {
		logger.Warn("KAFSCALE_PROXY_ADVERTISED_HOST not set; clients may not resolve the proxy address")
	}

	backendRetries := envInt("KAFSCALE_PROXY_BACKEND_RETRIES", 6)
	if backendRetries < 1 {
		backendRetries = 1
	}
	if backendBackoff <= 0 {
		backendBackoff = 500 * time.Millisecond
	}

	p := &proxy{
		security:             security,
		tlsObserver:          tlsObserver,
		addr:                 addr,
		advertisedHost:       advertisedHost,
		advertisedPort:       advertisedPort,
		backends:             backends,
		logger:               logger,
		dialTimeout:          5 * time.Second,
		responseWriteTimeout: time.Duration(envInt("KAFSCALE_RESPONSE_WRITE_TIMEOUT_MS", 30000)) * time.Millisecond,
		cacheTTL:             cacheTTL,
		apiVersions:          generateProxyApiVersions(),
		brokerAddrs:          make(map[string]string),
		topicNames:           make(map[[16]byte]string),
		backendRetries:       backendRetries,
		backendBackoff:       backendBackoff,
		// Default on: readiness requires a decodable Fetch round-trip. Set
		// KAFSCALE_PROXY_READYZ_FETCH_PROBE=false to fall back to the shallow
		// "a backend exists" check.
		readyzFetchProbe: envBoolDefault("KAFSCALE_PROXY_READYZ_FETCH_PROBE", true),
	}

	if healthAddr != "" {
		p.startHealthServer(ctx, healthAddr)
	}

	store, err := buildMetadataStore(ctx)
	if err != nil {
		logger.Error("metadata store init failed", "error", err)
		os.Exit(1)
	}
	if store == nil {
		logger.Error("KAFSCALE_PROXY_ETCD_ENDPOINTS not set; proxy cannot build metadata responses")
		os.Exit(1)
	}
	p.store = store

	if etcdStore, ok := store.(*metadata.EtcdStore); ok {
		router, err := metadata.NewPartitionRouter(ctx, etcdStore.EtcdClient(), logger)
		if err != nil {
			logger.Warn("partition router init failed; using round-robin routing", "error", err)
		} else {
			p.router = router
			logger.Info("partition-aware routing enabled")
		}
		groupRouter, err := metadata.NewGroupRouter(ctx, etcdStore.EtcdClient(), logger)
		if err != nil {
			logger.Warn("group router init failed; using round-robin routing for group ops", "error", err)
		} else {
			p.groupRouter = groupRouter
			logger.Info("group-aware routing enabled")
		}
	}
	if len(backends) > 0 {
		p.setCachedBackends(backends)
		p.touchHealthy()
		p.setReady(true)
	}
	p.initMetadataCache(ctx)

	if lfsEnvBoolDefault("KAFSCALE_PROXY_LFS_ENABLED", false) {
		lfsmod, err := initLFSModule(ctx, logger)
		if err != nil {
			logger.Error("lfs module init failed", "error", err)
			os.Exit(1)
		}
		p.lfs = lfsmod
		if etcdStore, ok := store.(*metadata.EtcdStore); ok {
			lfsmod.topicGeneration = etcdStore.TopicGeneration
			lfsmod.useSharedUploadSessions(etcdStore.EtcdClient())
		}
		if security != nil {
			lfsmod.authorizer = security.lfsACL
		}
		p.attachLFSModule(lfsmod)
		logger.Info("LFS module enabled")

		// Start LFS HTTP API if configured
		lfsHTTPAddr := strings.TrimSpace(os.Getenv("KAFSCALE_LFS_PROXY_HTTP_ADDR"))
		if lfsHTTPAddr != "" {
			startLFSHTTPServer(ctx, lfsmod, lfsHTTPAddr, tlsObserver, logger, os.Exit)
		}
		// Start LFS metrics server if configured
		lfsMetricsAddr := strings.TrimSpace(os.Getenv("KAFSCALE_LFS_PROXY_METRICS_ADDR"))
		if lfsMetricsAddr != "" {
			lfsmod.startMetricsServer(ctx, lfsMetricsAddr)
		}
	}

	if err := p.listenAndServe(ctx); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("proxy server error", "error", err)
		os.Exit(1)
	}
	if p.router != nil {
		p.router.Stop()
	}
	if p.groupRouter != nil {
		p.groupRouter.Stop()
	}
	if p.lfs != nil {
		p.lfs.Shutdown()
	}
}

func (p *proxy) attachLFSModule(m *lfsModule) {
	m.identityDial = p.dialBackend
	if len(p.backends) > 0 {
		m.backends = p.backends
		m.setCachedBackends(p.backends)
	}
	if p.store != nil {
		m.discoverBackends = p.currentBackends
		m.fallbackBackends = p.freshCachedBackends
		m.backendsUsable = p.listenerRoutable
		m.partitionOwner = p.partitionOwnerAddr
		m.forgetPartitionOwner = p.forgetPartitionRoute
	}
}

func envOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func envPort(key string, fallback int) int32 {
	if fallback < 1 || fallback > 65535 {
		fallback = 9092
	}
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return int32(fallback)
	}
	parsed, err := strconv.ParseInt(val, 10, 32)
	if err != nil || parsed < 1 || parsed > 65535 {
		return int32(fallback)
	}
	return int32(parsed)
}

func envInt(key string, fallback int) int {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(val)
	if err != nil {
		slog.Warn("invalid integer environment value, using default", "env", key, "value", val, "default", fallback)
		return fallback
	}
	return parsed
}

// envBoolDefault parses a boolean environment variable, falling back when the
// variable is unset or unparseable.
func envBoolDefault(key string, fallback bool) bool {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return fallback
	}
	switch strings.ToLower(val) {
	case "1", "true", "yes", "y", "on":
		return true
	case "0", "false", "no", "n", "off":
		return false
	default:
		return fallback
	}
}

func portFromAddr(addr string, fallback int) int {
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fallback
	}
	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil || port == 0 {
		return fallback
	}
	return int(port)
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		val := strings.TrimSpace(part)
		if val != "" {
			out = append(out, val)
		}
	}
	return out
}

func buildMetadataStore(ctx context.Context) (metadata.Store, error) {
	cfg, ok := proxyEtcdConfigFromEnv()
	if !ok {
		return nil, nil
	}
	return metadata.NewEtcdStore(ctx, metadata.ClusterMetadata{}, cfg)
}

func proxyEtcdConfigFromEnv() (metadata.EtcdStoreConfig, bool) {
	endpoints := strings.TrimSpace(os.Getenv("KAFSCALE_PROXY_ETCD_ENDPOINTS"))
	if endpoints == "" {
		return metadata.EtcdStoreConfig{}, false
	}
	return metadata.EtcdStoreConfig{
		Endpoints: strings.Split(endpoints, ","),
		Username:  os.Getenv("KAFSCALE_PROXY_ETCD_USERNAME"),
		Password:  os.Getenv("KAFSCALE_PROXY_ETCD_PASSWORD"),
	}, true
}

func (p *proxy) listenAndServe(ctx context.Context) error {
	ln, err := net.Listen("tcp", p.addr)
	if err != nil {
		return err
	}
	p.logger.Info("proxy listening", "addr", ln.Addr().String())
	atomic.StoreUint32(&p.started, 1)

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
			}
			if isTemporaryAcceptError(err) {
				p.logger.Warn("accept temporary error", "error", err)
				continue
			}
			return err
		}
		go p.handleConnection(ctx, conn)
	}
}

func (p *proxy) setReady(ready bool) {
	if ready {
		atomic.StoreUint32(&p.ready, 1)
		return
	}
	atomic.StoreUint32(&p.ready, 0)
}

func (p *proxy) isReady() bool {
	return atomic.LoadUint32(&p.ready) == 1
}

func (p *proxy) setCachedBackends(backends []string) {
	if len(backends) == 0 {
		return
	}
	copied := make([]string, len(backends))
	copy(copied, backends)
	p.cacheMu.Lock()
	p.cachedBackends = copied
	p.cacheMu.Unlock()
}

func (p *proxy) cachedBackendsSnapshot() []string {
	p.cacheMu.RLock()
	if len(p.cachedBackends) == 0 {
		p.cacheMu.RUnlock()
		return nil
	}
	copied := make([]string, len(p.cachedBackends))
	copy(copied, p.cachedBackends)
	p.cacheMu.RUnlock()
	return copied
}

func (p *proxy) freshCachedBackends() []string {
	if !p.cacheFresh() {
		return nil
	}
	return p.cachedBackendsSnapshot()
}

func (p *proxy) touchHealthy() {
	atomic.StoreInt64(&p.lastHealthy, time.Now().UnixNano())
}

func (p *proxy) cacheFresh() bool {
	last := atomic.LoadInt64(&p.lastHealthy)
	if last == 0 {
		return false
	}
	return time.Since(time.Unix(0, last)) <= p.cacheTTL
}

// partitionOwnerAddr returns the address of the broker that owns
// topic/partition according to the partition routes, or "" when it is not
// known.
func (p *proxy) partitionOwnerAddr(ctx context.Context, topic string, partition int32) string {
	if p.router == nil {
		return ""
	}
	ownerID := p.router.LookupOwner(topic, partition)
	if ownerID == "" {
		return ""
	}
	return p.brokerIDToAddr(ctx, ownerID)
}

func (p *proxy) preferredLeaders(ctx context.Context, topic string) map[int32]int32 {
	if p.store == nil {
		return nil
	}
	meta, err := p.store.Metadata(ctx, []string{topic})
	if err != nil || meta == nil {
		return nil
	}
	for _, t := range meta.Topics {
		if t.Topic == nil || *t.Topic != topic || t.ErrorCode != 0 {
			continue
		}
		leaders := make(map[int32]int32, len(t.Partitions))
		for _, part := range t.Partitions {
			if part.ErrorCode == 0 && part.Leader >= 0 {
				leaders[part.Partition] = part.Leader
			}
		}
		return leaders
	}
	return nil
}

func (p *proxy) preferredLeaderAddr(ctx context.Context, leaders map[int32]int32, partition int32) string {
	leader, ok := leaders[partition]
	if !ok {
		return ""
	}
	return p.brokerIDToAddr(ctx, strconv.Itoa(int(leader)))
}

func (p *proxy) forgetPartitionRoute(topic string, partition int32) {
	if p.router != nil {
		p.router.Invalidate(topic, partition)
	}
}

// listenerRoutable reports whether the Kafka listener may answer Metadata or
// route a request. With brokers discovered from etcd, routes, broker addresses
// and the metadata snapshot are only trusted while the last good etcd read is
// within the backend cache TTL. A stale cache gets one refresh attempt first so
// the listener opens again as soon as etcd is readable. Static backends and
// stores without etcd are not affected.
func (p *proxy) listenerRoutable(ctx context.Context) bool {
	if len(p.backends) > 0 {
		return true
	}
	if _, ok := p.store.(*metadata.EtcdStore); !ok {
		return true
	}
	if p.cacheFresh() {
		return true
	}
	p.refreshMetadataCache(ctx)
	return p.cacheFresh()
}

// checkReady uses cached state when fresh, falling back to a live metadata
// fetch only when the cache TTL has expired (e.g. no traffic for >60s).
// The fallback uses a short timeout to prevent health probes from blocking.
func (p *proxy) checkReady(ctx context.Context) bool {
	if !p.haveBackend(ctx) {
		return false
	}
	// A known backend is necessary but not sufficient. The proxy is a full
	// Fetch codec: it decodes, merges and re-encodes broker Fetch responses.
	// A proxy<->broker Fetch (de)serialization or connection-state mismatch
	// therefore breaks consume while Metadata and ListOffsets still answer
	// normally, so the shallow check above passes and the proxy would serve
	// traffic that silently returns zero records. Require a Fetch round-trip
	// that actually decodes before reporting Ready.
	if p.readyzFetchProbe {
		if len(p.backends) == 0 && p.etcdUnreachable(ctx) {
			p.logger.Debug("readyz fetch probe skipped during an etcd outage; staying Ready")
			return true
		}
		if err := p.fetchProbe(ctx); err != nil {
			p.logger.Warn("readyz fetch probe failed; staying NotReady", "error", err)
			return false
		}
	}
	return true
}

func (p *proxy) etcdUnreachable(ctx context.Context) bool {
	store, ok := p.store.(interface{ CheckReadiness(context.Context) error })
	if !ok {
		return false
	}
	checkCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	return store.CheckReadiness(checkCtx) != nil
}

// haveBackend reports whether the proxy knows of at least one broker backend.
// This is the shallow readiness check: cached state when fresh, falling back to
// a live metadata fetch only when the cache TTL has expired (e.g. no traffic
// for >60s). The fallback uses a short timeout so health probes do not block.
func (p *proxy) haveBackend(ctx context.Context) bool {
	if len(p.backends) > 0 {
		return true
	}
	if p.cacheFresh() && len(p.cachedBackendsSnapshot()) > 0 {
		return true
	}
	if p.store == nil {
		return false
	}
	checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	backends, err := p.currentBackends(checkCtx)
	return err == nil && len(backends) > 0
}

// fetchProbeTopicID is a non-zero, almost-certainly-unknown topic ID. Fetch
// v13 keys topics by ID rather than by name, so the broker resolves this ID,
// finds no match and returns a decodable UNKNOWN_TOPIC_ID response. That
// exercises the full v13 Fetch codec without depending on any real topic.
var fetchProbeTopicID = [16]byte{
	0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89,
	0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89,
}

// fetchProbeVersion is the highest Fetch version the proxy speaks. Probing the
// highest version is deliberate: it is the one real consumers negotiate and the
// one whose codec is most likely to diverge between proxy and broker.
const fetchProbeVersion int16 = 13

// buildFetchProbePayload encodes the readiness probe's Fetch request as a bare
// wire payload: request header plus body, with NO length prefix. forwardToBackend
// adds the frame length itself.
//
// Split out from fetchProbe so the encoding can be unit-tested without a
// backend. It is worth testing: a payload that is off by even the four header
// bytes is not a malformed Fetch, it is a different API key, and the broker
// answers that by closing the connection. The probe then reports EOF, which
// reads like a broken broker rather than a broken probe.
func buildFetchProbePayload() []byte {
	clientID := "kafscale-proxy-readyz"
	header := &protocol.RequestHeader{
		APIKey:        protocol.APIKeyFetch,
		APIVersion:    fetchProbeVersion,
		CorrelationID: 0,
		ClientID:      &clientID,
	}
	req := kmsg.NewPtrFetchRequest()
	req.Version = fetchProbeVersion
	req.ReplicaID = -1 // ordinary consumer
	req.MaxWaitMillis = 0
	req.MinBytes = 0
	probePart := kmsg.NewFetchRequestTopicPartition()
	probePart.Partition = 0
	probePart.FetchOffset = 0
	probePart.PartitionMaxBytes = 1
	probeTopic := kmsg.NewFetchRequestTopic()
	probeTopic.TopicID = fetchProbeTopicID
	probeTopic.Partitions = []kmsg.FetchRequestTopicPartition{probePart}
	req.Topics = []kmsg.FetchRequestTopic{probeTopic}
	// encodeFetchRequest already strips the size prefix that kmsg's
	// AppendRequest emits, so its result is exactly the bare payload
	// forwardToBackend expects. Do not strip again.
	return encodeFetchRequest(header, req)
}

// fetchProbe sends a minimal Fetch to a backend on a fresh connection and
// confirms the proxy can forward it and decode the response. The fresh
// connection matters: a stale or half-open pooled connection is detected too.
//
// Readiness therefore reflects "the broker actually serves Fetch" rather than
// "a backend exists", which also enforces coordinated startup ordering.
func (p *proxy) fetchProbe(ctx context.Context) error {
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	probeCtx = authn.WithPrincipal(probeCtx, authn.ProbePrincipal)

	conn, addr, err := p.connectBackendExcluding(probeCtx, nil)
	if err != nil {
		return fmt.Errorf("fetch probe: no backend: %w", err)
	}
	defer p.closeConn(conn, addr)

	respBytes, err := p.forwardToBackend(probeCtx, conn, addr, buildFetchProbePayload())
	if err != nil {
		return fmt.Errorf("fetch probe forward to %s: %w", addr, err)
	}
	// The same decode path the proxy uses for real fetches: strip the response
	// header, then kmsg ReadFrom.
	if _, err := parseFetchResponse(respBytes, fetchProbeVersion); err != nil {
		return fmt.Errorf("fetch probe from %s: %w", addr, err)
	}
	return nil
}

func (p *proxy) initMetadataCache(ctx context.Context) {
	if p.store == nil {
		return
	}
	p.refreshMetadataCache(ctx)
	// Periodic refresh pulls from etcd so cold-start races self-heal without restart.
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				p.refreshMetadataCache(ctx)
			}
		}
	}()
}

func (p *proxy) startHealthServer(ctx context.Context, addr string) {
	mux := http.NewServeMux()
	if handler := p.metricsHandler(); handler != nil {
		mux.Handle("/metrics", handler)
	}
	mux.HandleFunc("/tls/clients", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		clients := []authn.WeakTLSClient{}
		if p.tlsObserver != nil {
			clients = p.tlsObserver.RecentClients()
		}
		_ = json.NewEncoder(w).Encode(clients)
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if atomic.LoadUint32(&p.started) == 0 {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		if p.checkReady(r.Context()) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ready\n"))
			return
		}
		http.Error(w, "no backends available", http.StatusServiceUnavailable)
	})
	mux.HandleFunc("/livez", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	go func() {
		p.logger.Info("proxy health listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			p.logger.Warn("proxy health server error", "error", err)
		}
	}()
}

func (p *proxy) handleConnection(ctx context.Context, conn net.Conn) {
	var readerDone chan struct{}
	defer func() {
		_ = conn.Close()
		if readerDone != nil {
			<-readerDone
		}
	}()
	if p.security != nil {
		secured, authenticatedCtx, err := p.security.authenticate(ctx, conn)
		if err != nil {
			if !errors.Is(err, authn.ErrKeyExchangeRejected) {
				p.logger.Warn("client authentication failed", "remote_addr", conn.RemoteAddr().String(), "error", err)
			}
			return
		}
		conn, ctx = secured, authenticatedCtx
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var backendConn net.Conn
	var backendAddr string
	defer func() {
		if backendConn != nil {
			p.closeConn(backendConn, backendAddr)
		}
	}()
	pool := newConnPool(p.dialTimeout)
	pool.dial = p.dialBackend
	defer pool.Close()

	// Keep detecting client EOF while a routed request is waiting on a broker.
	// A single reader preserves framing and bounds pipelined read-ahead.
	clientGone := make(chan struct{})
	ctx = protocol.ContextWithClientGone(ctx, clientGone)
	writeFailed := false
	writeResponse := func(payload []byte) {
		if writeFailed {
			return
		}
		select {
		case <-clientGone:
			return
		default:
		}
		if err := protocol.WriteFrameWithDeadline(conn, payload, p.responseWriteTimeout); err != nil {
			writeFailed = true
			p.logger.Warn("write response failed", "error", err)
			_ = conn.Close()
		}
	}
	frames := make(chan *protocol.Frame, 1)
	readerDone = make(chan struct{})
	go func() {
		defer close(readerDone)
		defer close(frames)
		defer close(clientGone)
		for {
			frame, err := protocol.ReadFrame(conn)
			if err != nil {
				return
			}
			select {
			case frames <- frame:
			case <-ctx.Done():
				return
			}
		}
	}()
	for {
		var frame *protocol.Frame
		select {
		case frame = <-frames:
			if frame == nil || ctx.Err() != nil {
				return
			}
		case <-ctx.Done():
			return
		}
		header, body, err := protocol.ParseRequestHeader(frame.Payload)
		if err != nil {
			p.logger.Warn("parse request header failed", "error", err)
			return
		}

		if header.APIKey == protocol.APIKeyApiVersion {
			resp, err := p.handleApiVersions(ctx, header)
			if err != nil {
				p.logger.Warn("api versions handling failed", "error", err)
				return
			}
			writeResponse(resp)
			continue
		}

		if _, parsed, parseErr := protocol.ParseRequestBody(header, body); parseErr == nil {
			if response := protocol.UnsupportedTransactionResponse(parsed); response != nil {
				if produce, ok := parsed.(*kmsg.ProduceRequest); !ok || produce.Acks != 0 {
					writeResponse(protocol.EncodeResponse(header.CorrelationID, header.APIVersion, response))
				}
				continue
			}
		}

		if !p.isReady() || !p.listenerRoutable(ctx) {
			resp, ok, err := p.buildNotReadyResponse(header, body)
			if err != nil {
				p.logger.Warn("not-ready response build failed")
				return
			}
			if ok {
				if err := protocol.WriteFrameWithDeadline(conn, resp, p.responseWriteTimeout); err != nil {
					p.logger.Warn("write not-ready response failed", "error", err)
				}
			}
			return
		}

		switch header.APIKey {
		case protocol.APIKeyMetadata:
			var resp []byte
			var err error
			if p.security != nil && p.security.keyFile != "" {
				resp, err = p.brokerMetadata(ctx, header, frame.Payload, pool)
			} else {
				resp, err = p.handleMetadata(ctx, header, frame.Payload, pool)
			}
			if err != nil {
				p.logger.Warn("metadata handling failed", "remote_addr", conn.RemoteAddr().String(), "reason", metadataFailureReason(err))
				return
			}
			writeResponse(resp)
			continue
		case protocol.APIKeyDescribeConfigs:
			resp, err := p.handleDescribeConfigsRouting(ctx, header, frame.Payload, pool)
			if err != nil {
				p.logger.Warn("describe configs routing failed", "reason", "invalid_request")
				p.respondBackendError(writeResponse, header, body)
				return
			}
			writeResponse(resp)
			continue
		case protocol.APIKeyFindCoordinator:
			resp, err := p.handleFindCoordinator(header)
			if err != nil {
				p.logger.Warn("find coordinator handling failed", "error", err)
				return
			}
			writeResponse(resp)
			continue
		case protocol.APIKeyProduce:
			resp, err := p.handleProduceRouting(ctx, header, frame.Payload, pool)
			if err != nil {
				p.logger.Warn("produce routing failed", "error", err)
				p.respondBackendError(writeResponse, header, body)
				return
			}
			if resp == nil {
				// acks=0: no response expected by the client.
				continue
			}
			writeResponse(resp)
			continue
		case protocol.APIKeyFetch:
			resp, err := p.handleFetchRouting(ctx, header, frame.Payload, pool)
			if err != nil {
				select {
				case <-clientGone:
					continue
				default:
				}
				p.logger.Warn("fetch routing failed", "error", err)
				p.respondBackendError(writeResponse, header, body)
				return
			}
			writeResponse(resp)
			continue
		case protocol.APIKeyListOffsets, protocol.APIKeyOffsetForLeaderEpoch:
			if req, groups := p.routeByPartitionOwner(ctx, frame.Payload); req != nil {
				resp, err := p.forwardByPartitionOwner(ctx, header, req, groups, pool)
				if err != nil {
					select {
					case <-clientGone:
						continue
					default:
					}
					p.logger.Warn("partition owner routing failed", "error", err)
					p.respondBackendError(writeResponse, header, body)
					return
				}
				writeResponse(resp)
				continue
			}
		case protocol.APIKeyJoinGroup,
			protocol.APIKeySyncGroup,
			protocol.APIKeyHeartbeat,
			protocol.APIKeyLeaveGroup,
			protocol.APIKeyOffsetCommit,
			protocol.APIKeyOffsetFetch,
			protocol.APIKeyDeleteGroups,
			protocol.APIKeyDescribeGroups:
			resp, err := p.handleGroupRouting(ctx, header, frame.Payload, pool)
			if err != nil {
				select {
				case <-clientGone:
					continue
				default:
				}
				p.logger.Warn("group routing failed", "reason", groupFailureReason(err))
				p.respondBackendError(writeResponse, header, body)
				return
			}
			writeResponse(resp)
			continue
		default:
		}

		if backendConn == nil {
			backendConn, backendAddr, err = p.connectBackend(ctx)
			if err != nil {
				p.logger.Error("backend connect failed", "error", err)
				p.respondBackendError(writeResponse, header, body)
				return
			}
		}

		resp, err := p.forwardToBackend(ctx, backendConn, backendAddr, frame.Payload)
		if err != nil {
			p.closeConn(backendConn, backendAddr)
			backendConn, backendAddr, err = p.connectBackend(ctx)
			if err != nil {
				p.logger.Warn("backend reconnect failed", "error", err)
				p.respondBackendError(writeResponse, header, body)
				return
			}
			resp, err = p.forwardToBackend(ctx, backendConn, backendAddr, frame.Payload)
			if err != nil {
				p.logger.Warn("backend forward failed", "error", err)
				p.respondBackendError(writeResponse, header, body)
				return
			}
		}
		if changesTopics(header.APIKey) {
			p.metaFlight.Forget("refresh")
			p.refreshMetadataCache(ctx)
		}
		writeResponse(resp)
	}
}

func changesTopics(apiKey int16) bool {
	switch apiKey {
	case protocol.APIKeyCreateTopics, protocol.APIKeyDeleteTopics, protocol.APIKeyCreatePartitions:
		return true
	}
	return false
}

// connPool is a per-client-connection pool of backend TCP connections, keyed by
// broker address. Connections are reused across produces from the same client
// and cleaned up when the client disconnects.
type connPool struct {
	dial        func(context.Context, string) (net.Conn, error)
	conns       map[string]net.Conn
	dialTimeout time.Duration
}

func newConnPool(dialTimeout time.Duration) *connPool {
	return &connPool{
		conns:       make(map[string]net.Conn),
		dialTimeout: dialTimeout,
	}
}

// Borrow returns a pooled connection for addr (removing it from the pool), or
// dials a new one. The caller must either Return or close the connection.
func (cp *connPool) Borrow(ctx context.Context, addr string) (net.Conn, error) {
	if c, ok := cp.conns[addr]; ok {
		delete(cp.conns, addr)
		return c, nil
	}
	if cp.dial != nil {
		return cp.dial(ctx, addr)
	}
	dialer := net.Dialer{Timeout: cp.dialTimeout}
	return dialer.DialContext(ctx, "tcp", addr)
}

// Return puts a connection back into the pool, closing any existing connection
// for the same address.
func (cp *connPool) Return(addr string, conn net.Conn) {
	if old, ok := cp.conns[addr]; ok {
		_ = old.Close()
	}
	cp.conns[addr] = conn
}

// Close closes all pooled connections.
func (cp *connPool) Close() {
	for addr, c := range cp.conns {
		_ = c.Close()
		delete(cp.conns, addr)
	}
}

// handleProduceRouting routes produce requests to the partition-owning broker(s).
// The request is split by owning broker, forwarded concurrently, and responses
// are merged. On NOT_LEADER_OR_FOLLOWER, failed partitions are retried on a
// different broker.
//
// Returns (nil, nil) for acks=0 produces (fire-and-forget, no client response).
func (p *proxy) handleProduceRouting(ctx context.Context, header *protocol.RequestHeader, payload []byte, pool *connPool) ([]byte, error) {
	_, req, err := protocol.ParseRequest(payload)
	if err != nil {
		return p.forwardProduceRaw(ctx, payload, pool)
	}
	produceReq, ok := req.(*kmsg.ProduceRequest)
	if !ok || len(produceReq.Topics) == 0 {
		return p.forwardProduceRaw(ctx, payload, pool)
	}
	if produceReq.Acks != 0 {
		var stopWaiting context.CancelFunc
		ctx, stopWaiting = protocol.ContextUntilClientGone(ctx)
		defer stopWaiting()
	}

	// LFS rewrite: detect LFS_BLOB headers, upload to S3, replace values
	var lfsOrphans []orphanInfo
	if p.lfs != nil {
		rewritten, orphans, err := p.lfs.rewriteProduceRequest(ctx, header, produceReq)
		if err != nil {
			return nil, err
		}
		if rewritten {
			payload = nil // force re-encode in fanOut
			lfsOrphans = orphans
		}
	}

	if produceReq.Acks == 0 {
		written := p.fireAndForgetProduce(ctx, header, produceReq, payload, pool)
		if len(lfsOrphans) > 0 {
			p.lfs.trackUnconfirmedUploads(lfsOrphans, written)
		}
		return nil, nil
	}

	groups := p.groupPartitionsByBroker(ctx, produceReq, nil)
	resp, err := p.forwardProduce(ctx, header, produceReq, payload, groups, pool)
	if len(lfsOrphans) > 0 {
		confirmed := make(map[producePartition]bool)
		if err == nil {
			if result, parseErr := parseProduceResponse(resp, header.APIVersion); parseErr == nil {
				for _, topic := range result.Topics {
					for _, part := range topic.Partitions {
						if part.ErrorCode == 0 {
							confirmed[producePartition{topic.Topic, part.Partition}] = true
						}
					}
				}
			}
		}
		p.lfs.trackUnconfirmedUploads(lfsOrphans, confirmed)
	}
	return resp, err
}

// forwardProduceRaw forwards an unparseable produce payload to any backend.
// Used when the request can't be parsed (e.g. unsupported version).
func (p *proxy) forwardProduceRaw(ctx context.Context, payload []byte, pool *connPool) ([]byte, error) {
	conn, addr, err := p.connectForAddr(ctx, "", nil, pool)
	if err != nil {
		return nil, err
	}
	resp, err := p.forwardToBackend(ctx, conn, addr, payload)
	if err != nil {
		p.closeConn(conn, addr)
		return nil, err
	}
	pool.Return(addr, conn)
	return resp, nil
}

// fireAndForgetProduce writes a produce request to backends without reading a
// response. Used for acks=0 produces where the Kafka protocol specifies no
// server response.
func (p *proxy) fireAndForgetProduce(ctx context.Context, header *protocol.RequestHeader, req *kmsg.ProduceRequest, originalPayload []byte, pool *connPool) map[producePartition]bool {
	groups := p.groupPartitionsByBroker(ctx, req, nil)
	written := make(map[producePartition]bool)

	for addr, subReq := range groups {
		var payload []byte
		if originalPayload != nil && len(groups) == 1 {
			payload = originalPayload
		} else {
			payload = encodeProduceRequest(header, subReq)
		}

		conn, targetAddr, err := p.connectForAddr(ctx, addr, nil, pool)
		if err != nil {
			p.logger.Debug("fire-and-forget connect failed", "target", addr, "error", err)
			continue
		}
		if writeErr := protocol.WriteFrame(conn, payload); writeErr != nil {
			p.closeConn(conn, targetAddr)
			p.logger.Debug("fire-and-forget write failed", "target", targetAddr, "error", writeErr)
			continue
		}
		pool.Return(targetAddr, conn)
		for _, topic := range subReq.Topics {
			for _, part := range topic.Partitions {
				written[producePartition{topic.Topic, part.Partition}] = true
			}
		}
	}
	return written
}

// groupPartitionsByBroker groups topic-partitions by the owning broker's address.
// If include is non-nil, only partitions present in the include map are grouped.
// Partitions with no known owner are grouped under "" for round-robin fallback.
func (p *proxy) groupPartitionsByBroker(ctx context.Context, req *kmsg.ProduceRequest, include map[string]map[int32]bool) map[string]*kmsg.ProduceRequest {
	groups := make(map[string]*kmsg.ProduceRequest)
	topicIndices := make(map[string]map[string]int) // addr -> topic name -> index in subReq.Topics

	for _, topic := range req.Topics {
		var leaders map[int32]int32
		leadersLoaded := false
		var includeParts map[int32]bool
		if include != nil {
			includeParts = include[topic.Topic]
			if len(includeParts) == 0 {
				continue
			}
		}
		for _, part := range topic.Partitions {
			if includeParts != nil && !includeParts[part.Partition] {
				continue
			}
			addr := ""
			if p.router != nil {
				if ownerID := p.router.LookupOwner(topic.Topic, part.Partition); ownerID != "" {
					addr = p.brokerIDToAddr(ctx, ownerID)
				} else {
					if !leadersLoaded {
						leaders, leadersLoaded = p.preferredLeaders(ctx, topic.Topic), true
					}
					addr = p.preferredLeaderAddr(ctx, leaders, part.Partition)
				}
			}
			subReq, ok := groups[addr]
			if !ok {
				subReq = &kmsg.ProduceRequest{
					Version:       req.Version,
					Acks:          req.Acks,
					TimeoutMillis: req.TimeoutMillis,
					TransactionID: req.TransactionID,
				}
				groups[addr] = subReq
				topicIndices[addr] = make(map[string]int)
			}
			idx, ok := topicIndices[addr][topic.Topic]
			if !ok {
				idx = len(subReq.Topics)
				subReq.Topics = append(subReq.Topics, kmsg.ProduceRequestTopic{Topic: topic.Topic})
				topicIndices[addr][topic.Topic] = idx
			}
			subReq.Topics[idx].Partitions = append(subReq.Topics[idx].Partitions, part)
		}
	}
	coalesceProduceFallback(groups)
	return groups
}

// forwardProduce splits a produce request by broker, forwards each sub-request
// concurrently, and merges the responses. If any partitions are rejected with
// NOT_LEADER_OR_FOLLOWER, those partitions are retried on a different broker
// (up to maxRetries total attempts).
func (p *proxy) forwardProduce(ctx context.Context, header *protocol.RequestHeader, fullReq *kmsg.ProduceRequest, originalPayload []byte, groups map[string]*kmsg.ProduceRequest, pool *connPool) ([]byte, error) {
	const maxRetries = 3

	merged := &kmsg.ProduceResponse{Version: header.APIVersion}

	var failedPartitions map[string]map[int32]bool
	for attempt := 0; attempt < maxRetries; attempt++ {
		failedPartitions = nil
		triedBackends := make(map[string]bool)
		subResults := p.fanOutProduce(ctx, header, groups, originalPayload, triedBackends, pool)

		for _, r := range subResults {
			if r.err != nil {
				p.logger.Warn("produce forward failed", "target", r.target, "error", r.err)
				code := protocol.REQUEST_TIMED_OUT
				if r.unsent {
					code = protocol.NOT_LEADER_OR_FOLLOWER
				}
				addErrorForAllPartitions(merged, r.subReq, code)
				continue
			}
			if r.conn != nil {
				pool.Return(r.target, r.conn)
			}
			for _, topic := range r.subResp.Topics {
				for _, part := range topic.Partitions {
					if part.ErrorCode == protocol.NOT_LEADER_OR_FOLLOWER {
						if failedPartitions == nil {
							failedPartitions = make(map[string]map[int32]bool)
						}
						if failedPartitions[topic.Topic] == nil {
							failedPartitions[topic.Topic] = make(map[int32]bool)
						}
						failedPartitions[topic.Topic][part.Partition] = true
						p.refreshPartitionRoute(ctx, topicPartition{topic: topic.Topic, partition: part.Partition}, r.target)
					} else {
						tr := findOrAddTopicResponse(merged, topic.Topic)
						tr.Partitions = append(tr.Partitions, part)
					}
				}
			}
			if r.subResp.ThrottleMillis > merged.ThrottleMillis {
				merged.ThrottleMillis = r.subResp.ThrottleMillis
			}
		}

		if len(failedPartitions) == 0 {
			return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, merged), nil
		}

		groups = p.groupPartitionsByBroker(ctx, fullReq, failedPartitions)
		originalPayload = nil
		if len(groups) == 0 {
			break
		}
		p.logger.Debug("retrying NOT_LEADER partitions", "attempt", attempt+1, "partitions", len(failedPartitions))
	}

	for _, topic := range fullReq.Topics {
		failedParts, ok := failedPartitions[topic.Topic]
		if !ok {
			continue
		}
		tr := findOrAddTopicResponse(merged, topic.Topic)
		for _, part := range topic.Partitions {
			if failedParts[part.Partition] {
				tr.Partitions = append(tr.Partitions, produceErrorPartition(part.Partition, protocol.NOT_LEADER_OR_FOLLOWER))
			}
		}
	}
	return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, merged), nil
}

type fanOutResult struct {
	subReq  *kmsg.ProduceRequest
	subResp *kmsg.ProduceResponse
	conn    net.Conn // non-nil on success; caller must Return or Close
	target  string
	err     error
	unsent  bool
}

// fanOutProduce borrows connections and forwards sub-requests concurrently.
// When there's only one group and originalPayload is non-nil, the original
// payload is forwarded as-is (avoiding re-encoding).
func (p *proxy) fanOutProduce(ctx context.Context, header *protocol.RequestHeader, groups map[string]*kmsg.ProduceRequest, originalPayload []byte, triedBackends map[string]bool, pool *connPool) []fanOutResult {
	coalesceProduceFallback(groups)
	type workItem struct {
		subReq  *kmsg.ProduceRequest
		conn    net.Conn
		target  string
		payload []byte
	}
	work := make([]workItem, 0, len(groups))
	var connectErrors []fanOutResult

	canUseOriginal := originalPayload != nil && len(groups) == 1
	for addr, subReq := range groups {
		conn, targetAddr, err := p.connectForAddr(ctx, addr, triedBackends, pool)
		if err != nil {
			connectErrors = append(connectErrors, fanOutResult{subReq: subReq, target: addr, err: err, unsent: true})
			continue
		}

		var payload []byte
		if canUseOriginal {
			payload = originalPayload
		} else {
			payload = encodeProduceRequest(header, subReq)
		}
		work = append(work, workItem{subReq: subReq, conn: conn, target: targetAddr, payload: payload})
	}

	results := make([]fanOutResult, len(work))
	var wg sync.WaitGroup
	for i := range work {
		i := i
		w := work[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			respBytes, err := p.forwardToBackend(ctx, w.conn, w.target, w.payload)
			if err != nil {
				p.closeConn(w.conn, w.target)
				results[i] = fanOutResult{subReq: w.subReq, target: w.target, err: err}
				return
			}
			subResp, parseErr := parseProduceResponse(respBytes, header.APIVersion)
			if parseErr == nil && int32(binary.BigEndian.Uint32(respBytes)) != header.CorrelationID {
				parseErr = errors.New("produce response correlation mismatch")
			}
			if parseErr != nil {
				p.closeConn(w.conn, w.target)
				results[i] = fanOutResult{subReq: w.subReq, target: w.target, err: parseErr}
				return
			}
			results[i] = fanOutResult{subReq: w.subReq, subResp: subResp, conn: w.conn, target: w.target}
		}()
	}
	wg.Wait()

	return append(connectErrors, results...)
}

// errStaleRoutes means etcd has not been read successfully within the backend
// cache TTL, so cached routes and broker addresses are not used.
var errStaleRoutes = errors.New("etcd metadata is older than the backend cache TTL")

// connectForAddr borrows or dials a connection for the given addr. If addr is
// empty, a round-robin backend is selected (excluding triedBackends).
func (p *proxy) connectForAddr(ctx context.Context, addr string, exclude map[string]bool, pool *connPool) (net.Conn, string, error) {
	if !p.listenerRoutable(ctx) {
		return nil, "", errStaleRoutes
	}
	if addr != "" && !exclude[addr] {
		conn, err := pool.Borrow(ctx, addr)
		if err == nil {
			return conn, addr, nil
		}
	}
	return p.connectBackendExcluding(ctx, exclude)
}

func findOrAddTopicResponse(resp *kmsg.ProduceResponse, name string) *kmsg.ProduceResponseTopic {
	for i := range resp.Topics {
		if resp.Topics[i].Topic == name {
			return &resp.Topics[i]
		}
	}
	resp.Topics = append(resp.Topics, kmsg.ProduceResponseTopic{Topic: name})
	return &resp.Topics[len(resp.Topics)-1]
}

// addErrorForAllPartitions fills the response with errorCode for every partition
// in the sub-request (used when a broker is unreachable).
func addErrorForAllPartitions(resp *kmsg.ProduceResponse, req *kmsg.ProduceRequest, errorCode int16) {
	for _, topic := range req.Topics {
		topicResp := findOrAddTopicResponse(resp, topic.Topic)
		for _, part := range topic.Partitions {
			topicResp.Partitions = append(topicResp.Partitions, produceErrorPartition(part.Partition, errorCode))
		}
	}
}

func produceErrorPartition(partition int32, errorCode int16) kmsg.ProduceResponseTopicPartition {
	part := kmsg.NewProduceResponseTopicPartition()
	part.Partition = partition
	part.ErrorCode = errorCode
	part.BaseOffset = -1
	return part
}

func fetchErrorPartition(partition int32, errorCode int16) kmsg.FetchResponseTopicPartition {
	part := kmsg.NewFetchResponseTopicPartition()
	part.Partition = partition
	part.ErrorCode = errorCode
	part.HighWatermark = -1
	return part
}

// brokerIDToAddr resolves broker ID to address. Triggers a metadata fetch on
// cache miss.
func (p *proxy) brokerIDToAddr(ctx context.Context, brokerID string) string {
	p.brokerAddrMu.RLock()
	addr := p.brokerAddrs[brokerID]
	p.brokerAddrMu.RUnlock()
	if addr != "" {
		return addr
	}
	p.refreshMetadataCache(ctx)
	p.brokerAddrMu.RLock()
	addr = p.brokerAddrs[brokerID]
	p.brokerAddrMu.RUnlock()
	return addr
}

// connectBackendExcluding connects to a backend not in the exclude set.
// Uses the retry/backoff configured at startup.
func (p *proxy) connectBackendExcluding(ctx context.Context, exclude map[string]bool) (net.Conn, string, error) {
	var lastErr error
	for attempt := 0; attempt < p.backendRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		backends, err := p.currentBackends(ctx)
		if err != nil || len(backends) == 0 {
			if cached := p.cachedBackendsSnapshot(); len(cached) > 0 && p.cacheFresh() {
				backends = cached
			} else {
				lastErr = err
				if err := waitBackendRetry(ctx, p.backendBackoff); err != nil {
					return nil, "", err
				}
				continue
			}
		}

		startIndex := int(atomic.AddUint32(&p.rr, 1))
		for i := 0; i < len(backends); i++ {
			addr := backends[(startIndex+i)%len(backends)]
			if exclude[addr] {
				continue
			}
			conn, dialErr := p.dialBackend(ctx, addr)
			if dialErr == nil {
				return conn, addr, nil
			}
			lastErr = dialErr
		}
		if err := waitBackendRetry(ctx, p.backendBackoff); err != nil {
			return nil, "", err
		}
	}
	if lastErr == nil {
		lastErr = errors.New("no backends available")
	}
	return nil, "", lastErr
}

func waitBackendRetry(ctx context.Context, delay time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (p *proxy) handleApiVersions(ctx context.Context, header *protocol.RequestHeader) ([]byte, error) {
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.ErrorCode = protocol.NONE
	responseVersion := header.APIVersion
	if responseVersion < 0 || responseVersion > protocol.ApiVersionsMaxVersion {
		resp.ErrorCode = protocol.UNSUPPORTED_VERSION
		responseVersion = 0
	}
	resp.ApiKeys = append([]kmsg.ApiVersionsResponseApiKey(nil), p.apiVersions...)
	if resp.ErrorCode == protocol.NONE {
		maximum := p.createTopicsVersion(ctx)
		for i, api := range resp.ApiKeys {
			if api.ApiKey != protocol.APIKeyCreateTopics {
				continue
			}
			if maximum < api.MinVersion {
				resp.ApiKeys = append(resp.ApiKeys[:i], resp.ApiKeys[i+1:]...)
			} else {
				resp.ApiKeys[i].MaxVersion = min(api.MaxVersion, maximum)
			}
			break
		}
	}
	return protocol.EncodeResponse(header.CorrelationID, responseVersion, resp), nil
}

func (p *proxy) respondBackendError(write func([]byte), header *protocol.RequestHeader, body []byte) {
	resp, ok, err := p.buildNotReadyResponse(header, body)
	if err != nil || !ok {
		return
	}
	write(resp)
}

func (p *proxy) handleMetadata(ctx context.Context, header *protocol.RequestHeader, payload []byte, pool *connPool) ([]byte, error) {
	_, req, err := protocol.ParseRequest(payload)
	if err != nil {
		return nil, errors.Join(errMetadataRequest, err)
	}
	metaReq, ok := req.(*kmsg.MetadataRequest)
	if !ok {
		return nil, errMetadataRequest
	}
	if !p.listenerRoutable(ctx) {
		return nil, errors.Join(errMetadataBackend, errStaleRoutes)
	}

	meta, err := p.loadMetadata(ctx, metaReq)
	if err != nil {
		return nil, errors.Join(errMetadataBackend, err)
	}
	// Missing named topics must reach the broker's auto-create policy. Forward
	// the original request, including legacy versions and client flag defaults,
	// so direct, plain proxy, and mTLS clients get the same broker behavior.
	if metadataNeedsBroker(metaReq, meta) {
		response, err := p.brokerMetadata(ctx, header, payload, pool)
		if err != nil {
			return nil, err
		}
		p.refreshMetadataCache(ctx)
		return response, nil
	}
	resp := buildProxyMetadataResponse(meta, header.CorrelationID, header.APIVersion, p.advertisedHost, p.advertisedPort)
	return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, resp), nil
}

func metadataNeedsBroker(req *kmsg.MetadataRequest, meta *metadata.ClusterMetadata) bool {
	known := make(map[string]bool, len(meta.Topics))
	for _, topic := range meta.Topics {
		if topic.Topic != nil && topic.ErrorCode != protocol.UNKNOWN_TOPIC_OR_PARTITION {
			known[*topic.Topic] = true
		}
	}
	for _, topic := range req.Topics {
		if topic.TopicID == ([16]byte{}) && topic.Topic != nil && !known[*topic.Topic] {
			return true
		}
	}
	return false
}

func (p *proxy) handleFindCoordinator(header *protocol.RequestHeader) ([]byte, error) {
	resp := kmsg.NewPtrFindCoordinatorResponse()
	resp.ErrorCode = protocol.NONE
	resp.NodeID = 0
	resp.Host = p.advertisedHost
	resp.Port = p.advertisedPort
	return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, resp), nil
}

func (p *proxy) loadMetadata(ctx context.Context, req *kmsg.MetadataRequest) (*metadata.ClusterMetadata, error) {
	var zeroID [16]byte
	useIDs := false
	var topicNames []string
	if req.Topics != nil {
		for _, t := range req.Topics {
			if t.TopicID != zeroID {
				useIDs = true
				break
			}
			if t.Topic != nil {
				topicNames = append(topicNames, *t.Topic)
			}
		}
	}
	if !useIDs {
		return p.store.Metadata(ctx, topicNames)
	}
	all, err := p.store.Metadata(ctx, nil)
	if err != nil {
		return nil, err
	}
	index := make(map[[16]byte]protocol.MetadataTopic, len(all.Topics))
	for _, topic := range all.Topics {
		index[topic.TopicID] = topic
	}
	filtered := make([]protocol.MetadataTopic, 0, len(req.Topics))
	for _, t := range req.Topics {
		if t.TopicID == zeroID {
			continue
		}
		if topic, ok := index[t.TopicID]; ok {
			filtered = append(filtered, topic)
		} else {
			filtered = append(filtered, protocol.MetadataTopic{
				ErrorCode: protocol.UNKNOWN_TOPIC_ID,
				TopicID:   t.TopicID,
			})
		}
	}
	return &metadata.ClusterMetadata{
		Brokers:      all.Brokers,
		ClusterID:    all.ClusterID,
		ControllerID: all.ControllerID,
		Topics:       filtered,
	}, nil
}

func (p *proxy) buildNotReadyResponse(header *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	_, req, err := protocol.ParseRequestBody(header, body)
	if err != nil {
		return nil, false, err
	}
	encode := func(resp kmsg.Response) ([]byte, bool, error) {
		return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, resp), true, nil
	}
	switch header.APIKey {
	case protocol.APIKeyInitProducerID:
		resp := kmsg.NewPtrInitProducerIDResponse()
		resp.ErrorCode, resp.ProducerID, resp.ProducerEpoch = protocol.REQUEST_TIMED_OUT, -1, -1
		return encode(resp)
	case protocol.APIKeyMetadata:
		metaReq := req.(*kmsg.MetadataRequest)
		resp := kmsg.NewPtrMetadataResponse()
		resp.ControllerID = -1
		for _, t := range metaReq.Topics {
			mt := kmsg.NewMetadataResponseTopic()
			mt.ErrorCode = protocol.REQUEST_TIMED_OUT
			mt.Topic = t.Topic
			mt.TopicID = t.TopicID
			resp.Topics = append(resp.Topics, mt)
		}
		return encode(resp)
	case protocol.APIKeyFindCoordinator:
		resp := kmsg.NewPtrFindCoordinatorResponse()
		resp.ErrorCode = protocol.REQUEST_TIMED_OUT
		resp.NodeID = -1
		return encode(resp)
	case protocol.APIKeyProduce:
		prodReq := req.(*kmsg.ProduceRequest)
		resp := kmsg.NewPtrProduceResponse()
		for _, topic := range prodReq.Topics {
			rt := kmsg.NewProduceResponseTopic()
			rt.Topic = topic.Topic
			for _, part := range topic.Partitions {
				rp := kmsg.NewProduceResponseTopicPartition()
				rp.Partition = part.Partition
				rp.ErrorCode = protocol.REQUEST_TIMED_OUT
				rp.BaseOffset = -1
				rp.LogAppendTime = -1
				rp.LogStartOffset = -1
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return encode(resp)
	case protocol.APIKeyFetch:
		fetchReq := req.(*kmsg.FetchRequest)
		resp := kmsg.NewPtrFetchResponse()
		resp.ErrorCode = protocol.REQUEST_TIMED_OUT
		resp.SessionID = fetchReq.SessionID
		for _, topic := range fetchReq.Topics {
			rt := kmsg.NewFetchResponseTopic()
			rt.Topic = topic.Topic
			rt.TopicID = topic.TopicID
			for _, part := range topic.Partitions {
				rt.Partitions = append(rt.Partitions, fetchErrorPartition(part.Partition, protocol.NOT_LEADER_OR_FOLLOWER))
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return encode(resp)
	case protocol.APIKeyListOffsets:
		offsetReq := req.(*kmsg.ListOffsetsRequest)
		resp := kmsg.NewPtrListOffsetsResponse()
		for _, topic := range offsetReq.Topics {
			rt := kmsg.NewListOffsetsResponseTopic()
			rt.Topic = topic.Topic
			for _, part := range topic.Partitions {
				rp := kmsg.NewListOffsetsResponseTopicPartition()
				rp.Partition = part.Partition
				rp.ErrorCode = protocol.REQUEST_TIMED_OUT
				rp.Timestamp = -1
				rp.Offset = -1
				rp.LeaderEpoch = -1
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return encode(resp)
	case protocol.APIKeyJoinGroup:
		resp := kmsg.NewPtrJoinGroupResponse()
		resp.ErrorCode = protocol.REQUEST_TIMED_OUT
		resp.Generation = -1
		return encode(resp)
	case protocol.APIKeySyncGroup:
		resp := kmsg.NewPtrSyncGroupResponse()
		resp.ErrorCode = protocol.REQUEST_TIMED_OUT
		return encode(resp)
	case protocol.APIKeyHeartbeat:
		resp := kmsg.NewPtrHeartbeatResponse()
		resp.ErrorCode = protocol.REQUEST_TIMED_OUT
		return encode(resp)
	case protocol.APIKeyLeaveGroup:
		resp := kmsg.NewPtrLeaveGroupResponse()
		resp.ErrorCode = protocol.REQUEST_TIMED_OUT
		return encode(resp)
	case protocol.APIKeyOffsetCommit:
		commitReq := req.(*kmsg.OffsetCommitRequest)
		resp := kmsg.NewPtrOffsetCommitResponse()
		for _, topic := range commitReq.Topics {
			rt := kmsg.NewOffsetCommitResponseTopic()
			rt.Topic = topic.Topic
			for _, part := range topic.Partitions {
				rp := kmsg.NewOffsetCommitResponseTopicPartition()
				rp.Partition = part.Partition
				rp.ErrorCode = protocol.REQUEST_TIMED_OUT
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return encode(resp)
	case protocol.APIKeyOffsetFetch:
		ofReq := req.(*kmsg.OffsetFetchRequest)
		resp := kmsg.NewPtrOffsetFetchResponse()
		resp.ErrorCode = protocol.REQUEST_TIMED_OUT
		for _, topic := range ofReq.Topics {
			rt := kmsg.NewOffsetFetchResponseTopic()
			rt.Topic = topic.Topic
			for _, part := range topic.Partitions {
				rp := kmsg.NewOffsetFetchResponseTopicPartition()
				rp.Partition = part
				rp.Offset = -1
				rp.LeaderEpoch = -1
				rp.ErrorCode = protocol.REQUEST_TIMED_OUT
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return encode(resp)
	case protocol.APIKeyOffsetForLeaderEpoch:
		epochReq := req.(*kmsg.OffsetForLeaderEpochRequest)
		resp := kmsg.NewPtrOffsetForLeaderEpochResponse()
		for _, topic := range epochReq.Topics {
			rt := kmsg.NewOffsetForLeaderEpochResponseTopic()
			rt.Topic = topic.Topic
			for _, part := range topic.Partitions {
				rp := kmsg.NewOffsetForLeaderEpochResponseTopicPartition()
				rp.Partition = part.Partition
				rp.ErrorCode = protocol.REQUEST_TIMED_OUT
				rp.LeaderEpoch = -1
				rp.EndOffset = -1
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return encode(resp)
	case protocol.APIKeyDescribeGroups:
		descReq := req.(*kmsg.DescribeGroupsRequest)
		resp := kmsg.NewPtrDescribeGroupsResponse()
		for _, group := range descReq.Groups {
			rg := kmsg.NewDescribeGroupsResponseGroup()
			rg.ErrorCode = protocol.REQUEST_TIMED_OUT
			rg.Group = group
			resp.Groups = append(resp.Groups, rg)
		}
		return encode(resp)
	case protocol.APIKeyListGroups:
		resp := kmsg.NewPtrListGroupsResponse()
		resp.ErrorCode = protocol.REQUEST_TIMED_OUT
		return encode(resp)
	case protocol.APIKeyDescribeConfigs:
		descReq := req.(*kmsg.DescribeConfigsRequest)
		resp := kmsg.NewPtrDescribeConfigsResponse()
		for _, res := range descReq.Resources {
			rr := kmsg.NewDescribeConfigsResponseResource()
			rr.ErrorCode = protocol.REQUEST_TIMED_OUT
			rr.ResourceType = res.ResourceType
			rr.ResourceName = res.ResourceName
			resp.Resources = append(resp.Resources, rr)
		}
		return encode(resp)
	case protocol.APIKeyAlterConfigs:
		alterReq := req.(*kmsg.AlterConfigsRequest)
		resp := kmsg.NewPtrAlterConfigsResponse()
		for _, res := range alterReq.Resources {
			rr := kmsg.NewAlterConfigsResponseResource()
			rr.ErrorCode = protocol.REQUEST_TIMED_OUT
			rr.ResourceType = res.ResourceType
			rr.ResourceName = res.ResourceName
			resp.Resources = append(resp.Resources, rr)
		}
		return encode(resp)
	case protocol.APIKeyIncrementalAlterConfigs:
		alterReq := req.(*kmsg.IncrementalAlterConfigsRequest)
		resp := kmsg.NewPtrIncrementalAlterConfigsResponse()
		for _, res := range alterReq.Resources {
			rr := kmsg.NewIncrementalAlterConfigsResponseResource()
			rr.ErrorCode = protocol.REQUEST_TIMED_OUT
			rr.ResourceType = res.ResourceType
			rr.ResourceName = res.ResourceName
			resp.Resources = append(resp.Resources, rr)
		}
		return encode(resp)
	case protocol.APIKeyDescribeAcls:
		resp := kmsg.NewPtrDescribeACLsResponse()
		resp.ErrorCode = protocol.REQUEST_TIMED_OUT
		return encode(resp)
	case protocol.APIKeyCreatePartitions:
		createReq := req.(*kmsg.CreatePartitionsRequest)
		resp := kmsg.NewPtrCreatePartitionsResponse()
		for _, topic := range createReq.Topics {
			rt := kmsg.NewCreatePartitionsResponseTopic()
			rt.Topic = topic.Topic
			rt.ErrorCode = protocol.REQUEST_TIMED_OUT
			resp.Topics = append(resp.Topics, rt)
		}
		return encode(resp)
	case protocol.APIKeyCreateTopics:
		createReq := req.(*kmsg.CreateTopicsRequest)
		resp := kmsg.NewPtrCreateTopicsResponse()
		for _, topic := range createReq.Topics {
			rt := kmsg.NewCreateTopicsResponseTopic()
			rt.Topic = topic.Topic
			rt.ErrorCode = protocol.REQUEST_TIMED_OUT
			resp.Topics = append(resp.Topics, rt)
		}
		return encode(resp)
	case protocol.APIKeyDeleteTopics:
		delReq := req.(*kmsg.DeleteTopicsRequest)
		resp := kmsg.NewPtrDeleteTopicsResponse()
		for _, t := range delReq.Topics {
			rt := kmsg.NewDeleteTopicsResponseTopic()
			rt.Topic = t.Topic
			rt.TopicID = t.TopicID
			rt.ErrorCode = protocol.REQUEST_TIMED_OUT
			resp.Topics = append(resp.Topics, rt)
		}
		return encode(resp)
	case protocol.APIKeyDeleteGroups:
		delReq := req.(*kmsg.DeleteGroupsRequest)
		resp := kmsg.NewPtrDeleteGroupsResponse()
		for _, group := range delReq.Groups {
			rg := kmsg.NewDeleteGroupsResponseGroup()
			rg.Group = group
			rg.ErrorCode = protocol.REQUEST_TIMED_OUT
			resp.Groups = append(resp.Groups, rg)
		}
		return encode(resp)
	default:
		return nil, false, nil
	}
}

func generateProxyApiVersions() []kmsg.ApiVersionsResponseApiKey {
	supported := []struct {
		key      int16
		min, max int16
	}{
		{key: protocol.APIKeyApiVersion, min: 0, max: protocol.ApiVersionsMaxVersion},
		{key: protocol.APIKeyMetadata, min: 0, max: 12},
		{key: protocol.APIKeyProduce, min: 0, max: 9},
		{key: protocol.APIKeyInitProducerID, min: 0, max: 4},
		// librdkafka probes Fetch v4 before enabling magic-2 record batches.
		{key: protocol.APIKeyFetch, min: 4, max: 13},
		// Classic group feature probes require the original API versions too.
		{key: protocol.APIKeyFindCoordinator, min: 0, max: 3},
		{key: protocol.APIKeyListOffsets, min: 0, max: 4},
		{key: protocol.APIKeyJoinGroup, min: 0, max: 4},
		{key: protocol.APIKeySyncGroup, min: 0, max: 4},
		{key: protocol.APIKeyHeartbeat, min: 0, max: 4},
		{key: protocol.APIKeyLeaveGroup, min: 0, max: 4},
		{key: protocol.APIKeyOffsetCommit, min: 1, max: 3},
		{key: protocol.APIKeyOffsetFetch, min: 1, max: 5},
		{key: protocol.APIKeyDescribeGroups, min: 0, max: 5},
		{key: protocol.APIKeyListGroups, min: 0, max: 5},
		{key: protocol.APIKeyOffsetForLeaderEpoch, min: 3, max: 3},
		{key: protocol.APIKeyDescribeConfigs, min: 4, max: 4},
		{key: protocol.APIKeyAlterConfigs, min: 1, max: 1},
		{key: protocol.APIKeyIncrementalAlterConfigs, min: 0, max: 1},
		{key: protocol.APIKeyDescribeAcls, min: 0, max: 3},
		{key: protocol.APIKeyCreatePartitions, min: 0, max: 3},
		{key: protocol.APIKeyCreateTopics, min: 0, max: protocol.CreateTopicsMaxVersion},
		{key: protocol.APIKeyDeleteTopics, min: 0, max: 2},
		{key: protocol.APIKeyDeleteGroups, min: 0, max: 2},
	}
	entries := make([]kmsg.ApiVersionsResponseApiKey, 0, len(supported))
	for _, entry := range supported {
		entries = append(entries, kmsg.ApiVersionsResponseApiKey{
			ApiKey:     entry.key,
			MinVersion: entry.min,
			MaxVersion: entry.max,
		})
	}
	return entries
}

func buildProxyMetadataResponse(meta *metadata.ClusterMetadata, correlationID int32, version int16, host string, port int32) *kmsg.MetadataResponse {
	brokers := []protocol.MetadataBroker{{
		NodeID: 0,
		Host:   host,
		Port:   port,
	}}
	topics := make([]protocol.MetadataTopic, 0, len(meta.Topics))
	for _, topic := range meta.Topics {
		if topic.ErrorCode != protocol.NONE {
			topics = append(topics, topic)
			continue
		}
		partitions := make([]protocol.MetadataPartition, 0, len(topic.Partitions))
		for _, part := range topic.Partitions {
			partitions = append(partitions, protocol.MetadataPartition{
				ErrorCode:   part.ErrorCode,
				Partition:   part.Partition,
				Leader:      0,
				LeaderEpoch: part.LeaderEpoch,
				Replicas:    []int32{0},
				ISR:         []int32{0},
			})
		}
		topics = append(topics, protocol.MetadataTopic{
			ErrorCode:  topic.ErrorCode,
			Topic:      topic.Topic,
			TopicID:    topic.TopicID,
			IsInternal: topic.IsInternal,
			Partitions: partitions,
		})
	}
	resp := kmsg.NewPtrMetadataResponse()
	resp.Brokers = brokers
	resp.ClusterID = meta.ClusterID
	resp.ControllerID = 0
	resp.Topics = topics
	return resp
}

func (p *proxy) connectBackend(ctx context.Context) (net.Conn, string, error) {
	return p.connectBackendExcluding(ctx, nil)
}

func (p *proxy) currentBackends(ctx context.Context) ([]string, error) {
	if len(p.backends) > 0 {
		return p.backends, nil
	}
	if err := p.syncStoreSnapshot(ctx); err != nil {
		return nil, err
	}
	meta, err := p.store.Metadata(ctx, nil)
	if err != nil {
		return nil, err
	}
	addrs := brokerAddrsFromMetadata(meta.Brokers)
	if len(addrs) > 0 {
		p.setCachedBackends(addrs)
		p.touchHealthy()
		p.setReady(true)
	}
	p.updateBrokerAddrs(meta.Brokers)
	p.updateTopicNames(meta.Topics)
	return addrs, nil
}

// updateBrokerAddrs rebuilds the broker ID -> address mapping from metadata.
func (p *proxy) updateBrokerAddrs(brokers []protocol.MetadataBroker) {
	brokerAddrs := make(map[string]string, len(brokers))
	for _, broker := range brokers {
		if broker.Host == "" || broker.Port == 0 {
			continue
		}
		brokerAddrs[fmt.Sprintf("%d", broker.NodeID)] = fmt.Sprintf("%s:%d", broker.Host, broker.Port)
	}
	p.brokerAddrMu.Lock()
	p.brokerAddrs = brokerAddrs
	p.brokerAddrMu.Unlock()
}

// syncStoreSnapshot reloads the etcd metadata snapshot when the store supports it.
func (p *proxy) syncStoreSnapshot(ctx context.Context) error {
	if etcdStore, ok := p.store.(*metadata.EtcdStore); ok {
		if err := etcdStore.RefreshSnapshot(ctx); err != nil {
			p.logger.Warn("metadata snapshot sync failed", "error", err)
			return fmt.Errorf("metadata snapshot sync: %w", err)
		}
	}
	return nil
}

// refreshMetadataCache updates broker address and topic name caches from
// metadata. Concurrent calls are coalesced via singleflight. Uses a detached
// context so that a single caller's cancellation does not abort the shared fetch.
func (p *proxy) refreshMetadataCache(ctx context.Context) {
	if p.store == nil {
		return
	}
	fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, err, _ := p.metaFlight.Do("refresh", func() (interface{}, error) {
		if err := p.syncStoreSnapshot(fetchCtx); err != nil {
			return nil, err
		}
		meta, err := p.store.Metadata(fetchCtx, nil)
		if err != nil {
			return nil, err
		}
		p.updateBrokerAddrs(meta.Brokers)
		p.updateTopicNames(meta.Topics)
		if addrs := brokerAddrsFromMetadata(meta.Brokers); len(addrs) > 0 {
			p.setCachedBackends(addrs)
			p.touchHealthy()
			p.setReady(true)
		}
		return nil, nil
	})
	if err != nil {
		p.logger.Warn("metadata cache refresh failed", "error", err)
	}
}

func brokerAddrsFromMetadata(brokers []protocol.MetadataBroker) []string {
	addrs := make([]string, 0, len(brokers))
	for _, broker := range brokers {
		if broker.Host == "" || broker.Port == 0 {
			continue
		}
		addrs = append(addrs, fmt.Sprintf("%s:%d", broker.Host, broker.Port))
	}
	return addrs
}

func (p *proxy) updateTopicNames(topics []protocol.MetadataTopic) {
	names := make(map[[16]byte]string, len(topics))
	var zeroID [16]byte
	for _, topic := range topics {
		name := *topic.Topic
		if topic.TopicID != zeroID && name != "" {
			names[topic.TopicID] = name
		}
	}
	p.topicNamesMu.Lock()
	p.topicNames = names
	p.topicNamesMu.Unlock()
}

// resolveTopicID maps topic UUID to name. Triggers a metadata fetch on cache miss.
func (p *proxy) resolveTopicID(ctx context.Context, id [16]byte) string {
	p.topicNamesMu.RLock()
	name := p.topicNames[id]
	p.topicNamesMu.RUnlock()
	if name != "" {
		return name
	}
	p.refreshMetadataCache(ctx)
	p.topicNamesMu.RLock()
	name = p.topicNames[id]
	p.topicNamesMu.RUnlock()
	return name
}

func (p *proxy) forwardToBackend(ctx context.Context, conn net.Conn, backendAddr string, payload []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Close an in-flight backend connection on cancellation so the broker sees
	// the disconnect too. Wait for an already-started close before pooling reuse.
	closed := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { _ = conn.Close(); close(closed) })
	defer func() {
		if !stop() {
			<-closed
		}
	}()

	if err := protocol.WriteFrame(conn, payload); err != nil {
		return nil, err
	}
	frame, err := protocol.ReadFrame(conn)
	if err != nil {
		return nil, err
	}
	return frame.Payload, nil
}

// handleGroupRouting forwards group requests to the coordination lease owner,
// retrying on NOT_COORDINATOR. DescribeGroups is forwarded once without retry
// since it may span multiple groups on different brokers.
func (p *proxy) handleGroupRouting(ctx context.Context, header *protocol.RequestHeader, payload []byte, pool *connPool) ([]byte, error) {
	if header.APIKey == protocol.APIKeyJoinGroup {
		var stop context.CancelFunc
		ctx, stop = protocol.ContextUntilClientGone(ctx)
		defer stop()
	}

	if header.APIKey == protocol.APIKeyDeleteGroups {
		_, parsed, err := protocol.ParseRequest(payload)
		if err != nil {
			return nil, err
		}
		req := parsed.(*kmsg.DeleteGroupsRequest)
		if len(req.Groups) != 1 {
			return p.handleMultiGroupDelete(ctx, header, req, pool)
		}
	}
	groupID := p.extractGroupID(header.APIKey, payload)

	maxAttempts := 3
	if header.APIKey == protocol.APIKeyDescribeGroups {
		maxAttempts = 1
	}

	triedBackends := make(map[string]bool)

	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		targetAddr := ""
		if p.groupRouter != nil && groupID != "" {
			if ownerID := p.groupRouter.LookupOwner(groupID); ownerID != "" {
				targetAddr = p.brokerIDToAddr(ctx, ownerID)
			}
		}

		conn, actualAddr, err := p.connectForAddr(ctx, targetAddr, triedBackends, pool)
		if err != nil {
			continue
		}
		triedBackends[actualAddr] = true

		resp, err := p.forwardToBackend(ctx, conn, actualAddr, payload)
		if err != nil {
			p.closeConn(conn, actualAddr)
			continue
		}

		if groupID != "" {
			if ec, ok := protocol.GroupResponseErrorCode(header.APIKey, header.APIVersion, resp); ok && ec == protocol.NOT_COORDINATOR {
				pool.Return(actualAddr, conn)
				if p.groupRouter != nil {
					p.groupRouter.Invalidate(groupID)
				}
				p.logger.Debug("NOT_COORDINATOR, retrying group request",
					"group", groupID, "attempt", attempt+1, "broker", actualAddr)
				continue
			}
		}

		pool.Return(actualAddr, conn)
		return resp, nil
	}

	return nil, fmt.Errorf("group request for %q failed after %d attempts", groupID, maxAttempts)
}

// Route each deletion independently: groups in one admin request can have
// different owners, and retrying the whole batch could repeat successful deletes.
func (p *proxy) handleMultiGroupDelete(ctx context.Context, header *protocol.RequestHeader, req *kmsg.DeleteGroupsRequest, pool *connPool) ([]byte, error) {
	resp := kmsg.NewPtrDeleteGroupsResponse()
	for _, groupID := range req.Groups {
		sub := *req
		sub.Groups = []string{groupID}
		formatter := kmsg.NewRequestFormatter(kmsg.FormatterClientID(clientIDStr(header.ClientID)))
		wire := formatter.AppendRequest(nil, &sub, header.CorrelationID)
		result := kmsg.NewDeleteGroupsResponseGroup()
		result.Group, result.ErrorCode = groupID, protocol.REQUEST_TIMED_OUT
		payload, err := p.handleGroupRouting(ctx, header, wire[4:], pool)
		if err == nil {
			body, ok := protocol.SkipResponseHeader(header.APIKey, header.APIVersion, payload)
			decoded := kmsg.NewPtrDeleteGroupsResponse()
			decoded.Version = header.APIVersion
			if ok && decoded.ReadFrom(body) == nil && len(decoded.Groups) == 1 && decoded.Groups[0].Group == groupID {
				result = decoded.Groups[0]
				resp.ThrottleMillis = max(resp.ThrottleMillis, decoded.ThrottleMillis)
			}
		}
		resp.Groups = append(resp.Groups, result)
	}
	return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, resp), nil
}

func (p *proxy) extractGroupID(apiKey int16, payload []byte) string {
	_, req, err := protocol.ParseRequest(payload)
	if err != nil {
		return ""
	}
	switch r := req.(type) {
	case *kmsg.JoinGroupRequest:
		return r.Group
	case *kmsg.SyncGroupRequest:
		return r.Group
	case *kmsg.HeartbeatRequest:
		return r.Group
	case *kmsg.LeaveGroupRequest:
		return r.Group
	case *kmsg.OffsetCommitRequest:
		return r.Group
	case *kmsg.OffsetFetchRequest:
		return r.Group
	case *kmsg.DeleteGroupsRequest:
		if len(r.Groups) == 1 {
			return r.Groups[0]
		}
		return ""
	case *kmsg.DescribeGroupsRequest:
		if len(r.Groups) > 0 {
			return r.Groups[0]
		}
		return ""
	default:
		return ""
	}
}

// handleFetchRouting splits fetch requests by partition owner, fans out, and
// merges responses. Retries NOT_LEADER_OR_FOLLOWER on a different broker.
func (p *proxy) handleFetchRouting(ctx context.Context, header *protocol.RequestHeader, payload []byte, pool *connPool) ([]byte, error) {
	ctx, stopWaiting := protocol.ContextUntilClientGone(ctx)
	defer stopWaiting()

	_, req, err := protocol.ParseRequest(payload)
	if err != nil {
		return p.forwardFetchRaw(ctx, payload, pool)
	}
	fetchReq, ok := req.(*kmsg.FetchRequest)
	if !ok || len(fetchReq.Topics) == 0 {
		return p.forwardFetchRaw(ctx, payload, pool)
	}

	p.resolveFetchTopicNames(ctx, fetchReq)

	groups := p.groupFetchPartitionsByBroker(ctx, fetchReq, nil)
	return p.forwardFetch(ctx, header, fetchReq, payload, groups, pool)
}

// forwardFetchRaw forwards an unparseable fetch payload to any backend.
func (p *proxy) forwardFetchRaw(ctx context.Context, payload []byte, pool *connPool) ([]byte, error) {
	conn, addr, err := p.connectForAddr(ctx, "", nil, pool)
	if err != nil {
		return nil, err
	}
	resp, err := p.forwardToBackend(ctx, conn, addr, payload)
	if err != nil {
		p.closeConn(conn, addr)
		return nil, err
	}
	pool.Return(addr, conn)
	return resp, nil
}

// resolveFetchTopicNames resolves topic IDs to names so the partition router
// (which is keyed by name) can look up owners for v12+ requests.
func (p *proxy) resolveFetchTopicNames(ctx context.Context, req *kmsg.FetchRequest) {
	var zeroID [16]byte
	for i := range req.Topics {
		if req.Topics[i].Topic == "" && req.Topics[i].TopicID != zeroID {
			req.Topics[i].Topic = p.resolveTopicID(ctx, req.Topics[i].TopicID)
		}
	}
}

// fetchTopicKey returns name when available, or hex topic ID as fallback.
// Prevents unresolved v12+ topics (all name="") from colliding in maps.
func fetchTopicKey(name string, id [16]byte) string {
	if name != "" {
		return name
	}
	return fmt.Sprintf("id:%x", id)
}

// groupFetchPartitionsByBroker groups partitions by owning broker. If include
// is non-nil, only listed partitions are grouped. Unknown owners go under ""
// for round-robin.
func (p *proxy) groupFetchPartitionsByBroker(ctx context.Context, req *kmsg.FetchRequest, include map[string]map[int32]bool) map[string]*kmsg.FetchRequest {
	groups := make(map[string]*kmsg.FetchRequest)
	topicIndices := make(map[string]map[string]int) // addr -> topicKey -> index in subReq.Topics

	for _, topic := range req.Topics {
		topicName := topic.Topic
		key := fetchTopicKey(topicName, topic.TopicID)
		var leaders map[int32]int32
		leadersLoaded := false
		var includeParts map[int32]bool
		if include != nil {
			includeParts = include[key]
			if len(includeParts) == 0 {
				continue
			}
		}
		for _, part := range topic.Partitions {
			if includeParts != nil && !includeParts[part.Partition] {
				continue
			}
			addr := ""
			if p.router != nil && topicName != "" {
				if ownerID := p.router.LookupOwner(topicName, part.Partition); ownerID != "" {
					addr = p.brokerIDToAddr(ctx, ownerID)
				} else {
					if !leadersLoaded {
						leaders, leadersLoaded = p.preferredLeaders(ctx, topicName), true
					}
					addr = p.preferredLeaderAddr(ctx, leaders, part.Partition)
				}
			}
			subReq, ok := groups[addr]
			if !ok {
				subReq = &kmsg.FetchRequest{
					Version:        req.Version,
					ReplicaID:      req.ReplicaID,
					MaxWaitMillis:  req.MaxWaitMillis,
					MinBytes:       req.MinBytes,
					MaxBytes:       req.MaxBytes,
					IsolationLevel: req.IsolationLevel,
					SessionID:      req.SessionID,
					SessionEpoch:   req.SessionEpoch,
				}
				groups[addr] = subReq
				topicIndices[addr] = make(map[string]int)
			}
			idx, ok := topicIndices[addr][key]
			if !ok {
				idx = len(subReq.Topics)
				subReq.Topics = append(subReq.Topics, kmsg.FetchRequestTopic{
					Topic:   topic.Topic,
					TopicID: topic.TopicID,
				})
				topicIndices[addr][key] = idx
			}
			subReq.Topics[idx].Partitions = append(subReq.Topics[idx].Partitions, part)
		}
	}
	coalesceFetchFallback(groups)
	return groups
}

type fetchFanOutResult struct {
	route   string // Original group key, even when dialing falls back to another broker.
	subReq  *kmsg.FetchRequest
	subResp *kmsg.FetchResponse
	conn    net.Conn
	target  string
	err     error
}

// forwardFetch fans out sub-requests, merges responses, and retries
// NOT_LEADER_OR_FOLLOWER or transport/decode errors on fresh connections.
func (p *proxy) forwardFetch(ctx context.Context, header *protocol.RequestHeader, fullReq *kmsg.FetchRequest, originalPayload []byte, groups map[string]*kmsg.FetchRequest, pool *connPool) ([]byte, error) {
	const maxRetries = 3

	merged := &kmsg.FetchResponse{
		Version:   header.APIVersion,
		SessionID: fullReq.SessionID,
	}

	var failedPartitions map[string]map[int32]bool
	for attempt := 0; attempt < maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		failedPartitions = nil
		triedBackends := make(map[string]bool)
		subResults := p.fanOutFetch(ctx, header, groups, originalPayload, triedBackends, pool)

		for _, r := range subResults {
			if r.err != nil {
				p.logger.Warn("fetch forward failed", "target", r.target, "error", r.err)
				if r.target != "" {
					triedBackends[r.target] = true
				}
				if attempt == maxRetries-1 {
					addFetchErrorForAllPartitions(merged, r.subReq, protocol.NOT_LEADER_OR_FOLLOWER)
				} else {
					for _, topic := range r.subReq.Topics {
						key := fetchTopicKey(topic.Topic, topic.TopicID)
						if failedPartitions == nil {
							failedPartitions = make(map[string]map[int32]bool)
						}
						if failedPartitions[key] == nil {
							failedPartitions[key] = make(map[int32]bool)
						}
						for _, part := range topic.Partitions {
							failedPartitions[key][part.Partition] = true
						}
					}
				}
				continue
			}
			if r.conn != nil {
				pool.Return(r.target, r.conn)
			}
			if r.subResp.ErrorCode != 0 {
				merged.ErrorCode = r.subResp.ErrorCode
			}
			for _, topic := range r.subResp.Topics {
				for _, part := range topic.Partitions {
					if part.ErrorCode == protocol.NOT_LEADER_OR_FOLLOWER {
						topicName := topic.Topic
						if topicName == "" {
							topicName = p.resolveTopicID(ctx, topic.TopicID)
						}
						key := fetchTopicKey(topicName, topic.TopicID)
						if failedPartitions == nil {
							failedPartitions = make(map[string]map[int32]bool)
						}
						if failedPartitions[key] == nil {
							failedPartitions[key] = make(map[int32]bool)
						}
						failedPartitions[key][part.Partition] = true
						if topicName != "" {
							p.refreshPartitionRoute(ctx, topicPartition{topic: topicName, partition: part.Partition}, r.target)
						}
					} else {
						tr := findOrAddFetchTopicResponse(merged, topic.Topic, topic.TopicID)
						tr.Partitions = append(tr.Partitions, part)
					}
				}
			}
			if r.subResp.ThrottleMillis > merged.ThrottleMillis {
				merged.ThrottleMillis = r.subResp.ThrottleMillis
			}
		}

		if len(failedPartitions) == 0 {
			return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, merged), nil
		}

		groups = p.groupFetchPartitionsByBroker(ctx, fullReq, failedPartitions)
		if fetchResponseHasRecords(merged) {
			groups = fetchGroupsWithWait(groups, 0)
		}
		originalPayload = nil
		if len(groups) == 0 {
			break
		}
		p.logger.Debug("retrying fetch partitions", "attempt", attempt+1, "partitions", len(failedPartitions))
	}

	for _, topic := range fullReq.Topics {
		key := fetchTopicKey(topic.Topic, topic.TopicID)
		failedParts, ok := failedPartitions[key]
		if !ok {
			continue
		}
		tr := findOrAddFetchTopicResponse(merged, topic.Topic, topic.TopicID)
		for _, part := range topic.Partitions {
			if failedParts[part.Partition] {
				tr.Partitions = append(tr.Partitions, fetchErrorPartition(part.Partition, protocol.NOT_LEADER_OR_FOLLOWER))
			}
		}
	}
	return protocol.EncodeResponse(header.CorrelationID, header.APIVersion, merged), nil
}

// fanOutFetchOnce interrupts outstanding long polls once a broker returns records.
func (p *proxy) fanOutFetchOnce(ctx context.Context, header *protocol.RequestHeader, groups map[string]*kmsg.FetchRequest, originalPayload []byte, triedBackends map[string]bool, pool *connPool) []fetchFanOutResult {
	coalesceFetchFallback(groups)
	type workItem struct {
		subReq       *kmsg.FetchRequest
		conn         net.Conn
		addr, target string
		payload      []byte
		ctx          context.Context
		cancel       context.CancelFunc
	}
	work := make([]workItem, 0, len(groups))
	var connectErrors []fetchFanOutResult

	canUseOriginal := originalPayload != nil && len(groups) == 1
	for addr, subReq := range groups {
		conn, targetAddr, err := p.connectForAddr(ctx, addr, triedBackends, pool)
		if err != nil {
			connectErrors = append(connectErrors, fetchFanOutResult{route: addr, subReq: subReq, target: addr, err: err})
			continue
		}

		var payload []byte
		if canUseOriginal {
			payload = originalPayload
		} else {
			payload = encodeFetchRequest(header, subReq)
		}
		subCtx, cancel := context.WithCancel(ctx)
		work = append(work, workItem{subReq: subReq, conn: conn, addr: addr, target: targetAddr, payload: payload, ctx: subCtx, cancel: cancel})
	}

	type completedFetch struct {
		index  int
		result fetchFanOutResult
	}
	completed := make(chan completedFetch, len(work))
	for i, w := range work {
		go func() {
			defer w.cancel()
			result := fetchFanOutResult{route: w.addr, subReq: w.subReq, target: w.target}
			wire, err := p.forwardToBackend(w.ctx, w.conn, w.target, w.payload)
			if err == nil {
				result.subResp, err = parseFetchResponse(wire, header.APIVersion)
			}
			result.err = err
			// A complete response may race with cancellation. Keep the response,
			// but never pool a socket that cancellation may already have closed.
			if err == nil && w.ctx.Err() == nil {
				result.conn = w.conn
			} else {
				_ = w.conn.Close()
			}
			completed <- completedFetch{index: i, result: result}
		}()
	}
	results := make([]fetchFanOutResult, len(work))
	done := make([]bool, len(work))
	interrupted := make([]bool, len(work))
	progress := false
	for range work {
		received := <-completed
		results[received.index] = received.result
		done[received.index] = true
		if !progress && fetchResponseHasRecords(received.result.subResp) {
			progress = true
			for i, w := range work {
				if !done[i] && w.subReq.MaxWaitMillis > 0 && w.subReq.MinBytes > 0 {
					interrupted[i] = true
					w.cancel()
				}
			}
		}
	}
	pending := make(map[string]*kmsg.FetchRequest)
	for i, result := range results {
		if interrupted[i] && result.err != nil && ctx.Err() == nil {
			// Fetch does not commit consumer offsets. Repeat those same offsets
			// without waiting on a fresh socket to preserve real partition data
			// and watermarks, including records arriving during cancellation.
			request := *result.subReq
			request.MaxWaitMillis = 0
			pending[work[i].addr] = &request
		} else {
			connectErrors = append(connectErrors, result)
		}
	}
	if len(pending) > 0 {
		connectErrors = append(connectErrors, p.fanOutFetchOnce(ctx, header, pending, nil, triedBackends, pool)...)
	}
	return connectErrors
}

func findOrAddFetchTopicResponse(resp *kmsg.FetchResponse, name string, topicID [16]byte) *kmsg.FetchResponseTopic {
	var zeroID [16]byte
	for i := range resp.Topics {
		if topicID != zeroID {
			if resp.Topics[i].TopicID == topicID {
				return &resp.Topics[i]
			}
		} else {
			if resp.Topics[i].Topic == name {
				return &resp.Topics[i]
			}
		}
	}
	resp.Topics = append(resp.Topics, kmsg.FetchResponseTopic{Topic: name, TopicID: topicID})
	return &resp.Topics[len(resp.Topics)-1]
}

func addFetchErrorForAllPartitions(resp *kmsg.FetchResponse, req *kmsg.FetchRequest, errorCode int16) {
	for _, topic := range req.Topics {
		tr := findOrAddFetchTopicResponse(resp, topic.Topic, topic.TopicID)
		for _, part := range topic.Partitions {
			tr.Partitions = append(tr.Partitions, fetchErrorPartition(part.Partition, errorCode))
		}
	}
}

// encodeProduceRequest serializes a produce request with header into a wire frame.
func encodeProduceRequest(header *protocol.RequestHeader, req *kmsg.ProduceRequest) []byte {
	formatter := kmsg.NewRequestFormatter(kmsg.FormatterClientID(clientIDStr(header.ClientID)))
	b := formatter.AppendRequest(nil, req, header.CorrelationID)
	// AppendRequest emits a 4-byte size prefix, but WriteFrame re-adds one;
	// strip it here so the wire frame is single-prefixed (header+body only).
	if len(b) < 4 {
		return b
	}
	return b[4:]
}

// parseProduceResponse deserializes a produce response from wire bytes.
func parseProduceResponse(data []byte, version int16) (*kmsg.ProduceResponse, error) {
	body, ok := protocol.SkipResponseHeader(protocol.APIKeyProduce, version, data)
	if !ok {
		return nil, fmt.Errorf("produce response too short or malformed header")
	}
	resp := kmsg.NewPtrProduceResponse()
	resp.SetVersion(version)
	if err := resp.ReadFrom(body); err != nil {
		return nil, fmt.Errorf("decode produce response v%d: %w", version, err)
	}
	return resp, nil
}

// encodeFetchRequest serializes a fetch request with header into a wire frame.
func encodeFetchRequest(header *protocol.RequestHeader, req *kmsg.FetchRequest) []byte {
	formatter := kmsg.NewRequestFormatter(kmsg.FormatterClientID(clientIDStr(header.ClientID)))
	b := formatter.AppendRequest(nil, req, header.CorrelationID)
	// AppendRequest emits a 4-byte size prefix, but WriteFrame re-adds one;
	// strip it here so the wire frame is single-prefixed (header+body only).
	if len(b) < 4 {
		return b
	}
	return b[4:]
}

// parseFetchResponse deserializes a fetch response from wire bytes.
func parseFetchResponse(data []byte, version int16) (*kmsg.FetchResponse, error) {
	body, ok := protocol.SkipResponseHeader(protocol.APIKeyFetch, version, data)
	if !ok {
		return nil, fmt.Errorf("fetch response too short or malformed header")
	}
	resp := kmsg.NewPtrFetchResponse()
	resp.SetVersion(version)
	if err := resp.ReadFrom(body); err != nil {
		return nil, fmt.Errorf("decode fetch response v%d: %w", version, err)
	}
	return resp, nil
}

func clientIDStr(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func (p *proxy) closeConn(conn net.Conn, addr string) {
	if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) && p.logger != nil {
		p.logger.Debug("backend connection close failed", "addr", addr, "error", err)
	}
}

func isTemporaryAcceptError(err error) bool {
	if errors.Is(err, net.ErrClosed) {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	for _, errno := range []syscall.Errno{syscall.EINTR, syscall.EAGAIN, syscall.EMFILE, syscall.ENFILE, syscall.ENOBUFS, syscall.ENOMEM, syscall.ECONNABORTED, syscall.ECONNRESET} {
		if errors.Is(err, errno) {
			return true
		}
	}
	return false
}
