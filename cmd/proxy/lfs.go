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
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/KafScale/platform/v2/internal/s3env"
	"github.com/KafScale/platform/v2/pkg/metadata"
	"log/slog"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KafScale/platform/v2/pkg/acl"
	"github.com/KafScale/platform/v2/pkg/authn"
	"github.com/KafScale/platform/v2/pkg/lfs"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/google/uuid"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	defaultLFSMaxBlob              = int64(5 << 30)
	defaultLFSChunkSize            = int64(5 << 20)
	defaultLFSDialTimeoutMs        = 5000
	lfsProduceTimeoutMillis        = 15000
	defaultLFSMetadataTimeoutMs    = 3000
	defaultLFSBackendBackoffMs     = 500
	defaultLFSS3HealthIntervalSec  = 30
	defaultLFSHTTPReadTimeoutSec   = 30
	defaultLFSHTTPWriteTimeoutSec  = 300
	defaultLFSHTTPIdleTimeoutSec   = 60
	defaultLFSHTTPHeaderTimeoutSec = 10
	defaultLFSHTTPMaxHeaderBytes   = 1 << 20
	defaultLFSHTTPShutdownSec      = 10
	defaultLFSTopicMaxLength       = 249
	defaultLFSDownloadTTLSec       = 120
	defaultLFSUploadSessionTTLSec  = 3600
)

// lfsModule encapsulates LFS functionality as a feature-flagged module
// inside the existing proxy. When enabled, it intercepts produce requests
// to detect LFS_BLOB headers, uploads payloads to S3, and replaces record
// values with JSON envelopes — all before the existing partition-aware fan-out.
type lfsModule struct {
	topicGeneration      func(context.Context, string) (int64, error)
	metadataTimeout      time.Duration
	authorizer           *acl.Authorizer
	identityDial         func(context.Context, string) (net.Conn, error)
	logger               *slog.Logger
	s3Uploader           *s3Uploader
	s3Bucket             string
	s3Namespace          string
	maxBlob              int64
	chunkSize            int64
	checksumAlg          string
	proxyID              string
	metrics              *lfsMetrics
	tracker              *LfsOpsTracker
	s3Healthy            uint32
	corrID               uint32
	httpAPIKey           string
	httpReadTimeout      time.Duration
	httpWriteTimeout     time.Duration
	httpIdleTimeout      time.Duration
	httpHeaderTimeout    time.Duration
	httpMaxHeaderBytes   int
	httpShutdownTimeout  time.Duration
	topicMaxLength       int
	downloadTTLMax       time.Duration
	presignEnabled       bool
	dialTimeout          time.Duration
	backendTLSConfig     *tls.Config
	backendSASLMechanism string
	backendSASLUsername  string
	backendSASLPassword  string
	httpTLSConfig        *tls.Config
	httpTLSCertFile      string
	httpTLSKeyFile       string
	tlsObserver          *authn.TLSObserver
	uploadSessionTTL     time.Duration
	uploadMu             sync.Mutex
	uploadSessions       map[string]*uploadSession
	idleMu               sync.Mutex
	idleBackends         []lfsIdleBackend
	sharedUploadSessions bool
	uploadSessionClient  *clientv3.Client

	// backends and connectivity for the HTTP API path (which needs its own
	// backend connections, independent of the proxy's connection pool)
	backendRetries   int
	backendBackoff   time.Duration
	backends         []string
	discoverBackends func(context.Context) ([]string, error)
	fallbackBackends func() []string
	cacheMu          sync.RWMutex
	cachedBackends   []string
	rr               uint32
	// backendsUsable reports whether brokers discovered from etcd are still
	// within the backend cache TTL. Nil means there is no such limit.
	backendsUsable func(context.Context) bool
	// partitionOwner returns the address of the broker that owns a partition
	// according to the etcd partition routes, or "" when it is not known.
	partitionOwner func(ctx context.Context, topic string, partition int32) string
	// forgetPartitionOwner drops a cached partition route that a broker
	// rejected.
	forgetPartitionOwner func(topic string, partition int32)
	unreachableMu        sync.Mutex
	unreachableOwners    map[string]time.Time
	now                  func() time.Time
}

var blockedBucketNames = []string{
	"kafscale-lfs",
	"kafscale-lfs-dev",
	"kafscale-lfs-staging",
	"kafscale-example",
}

func normalizeAWSCredentialEnv() {
	for _, key := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"} {
		val, ok := os.LookupEnv(key)
		if !ok {
			continue
		}
		if trimmed := s3env.Trim(val); trimmed == "" {
			_ = os.Unsetenv(key)
		} else if trimmed != val {
			_ = os.Setenv(key, trimmed)
		}
	}
}

func initLFSModule(ctx context.Context, logger *slog.Logger) (*lfsModule, error) {
	s3Bucket := strings.TrimSpace(os.Getenv("KAFSCALE_LFS_PROXY_S3_BUCKET"))
	if s3Bucket == "" {
		return nil, fmt.Errorf("KAFSCALE_LFS_PROXY_S3_BUCKET is required when LFS is enabled")
	}
	for _, blocked := range blockedBucketNames {
		if s3Bucket == blocked {
			return nil, fmt.Errorf("KAFSCALE_LFS_PROXY_S3_BUCKET=%q is a known unsafe example name and must not be used — configure your own bucket", blocked)
		}
	}
	s3Region := s3env.Trim(os.Getenv("KAFSCALE_LFS_PROXY_S3_REGION"))
	if s3Region == "" {
		return nil, fmt.Errorf("KAFSCALE_LFS_PROXY_S3_REGION is required when LFS is enabled")
	}
	s3Endpoint := s3env.Trim(os.Getenv("KAFSCALE_LFS_PROXY_S3_ENDPOINT"))
	s3PublicURL := s3env.Trim(os.Getenv("KAFSCALE_LFS_PROXY_S3_PUBLIC_ENDPOINT"))
	normalizeAWSCredentialEnv()
	s3AccessKey := s3env.Trim(os.Getenv("KAFSCALE_LFS_PROXY_S3_ACCESS_KEY"))
	s3SecretKey := s3env.Trim(os.Getenv("KAFSCALE_LFS_PROXY_S3_SECRET_KEY"))
	s3SessionToken := s3env.Trim(os.Getenv("KAFSCALE_LFS_PROXY_S3_SESSION_TOKEN"))
	s3KMSKeyARN := s3env.Trim(os.Getenv("KAFSCALE_LFS_PROXY_S3_KMS_ARN"))
	forcePathStyle := lfsEnvBoolDefault("KAFSCALE_LFS_PROXY_S3_FORCE_PATH_STYLE", s3Endpoint != "")
	s3EnsureBucket := lfsEnvBoolDefault("KAFSCALE_LFS_PROXY_S3_ENSURE_BUCKET", false)
	maxBlob := lfsEnvInt64("KAFSCALE_LFS_PROXY_MAX_BLOB_SIZE", defaultLFSMaxBlob)
	chunkSize := lfsEnvInt64("KAFSCALE_LFS_PROXY_CHUNK_SIZE", defaultLFSChunkSize)
	proxyID := strings.TrimSpace(os.Getenv("KAFSCALE_LFS_PROXY_ID"))
	s3Namespace := lfsEnvOrDefault("KAFSCALE_S3_NAMESPACE", "default")
	checksumAlg := lfsEnvOrDefault("KAFSCALE_LFS_PROXY_CHECKSUM_ALGO", "sha256")
	httpAPIKey := strings.TrimSpace(os.Getenv("KAFSCALE_LFS_PROXY_HTTP_API_KEY"))
	dialTimeout := time.Duration(envInt("KAFSCALE_LFS_PROXY_DIAL_TIMEOUT_MS", defaultLFSDialTimeoutMs)) * time.Millisecond
	backendRetries := envInt("KAFSCALE_LFS_PROXY_BACKEND_RETRIES", 6)
	if backendRetries < 1 {
		backendRetries = 1
	}
	backendBackoff := time.Duration(envInt("KAFSCALE_LFS_PROXY_BACKEND_BACKOFF_MS", defaultLFSBackendBackoffMs)) * time.Millisecond
	if backendBackoff <= 0 {
		backendBackoff = time.Duration(defaultLFSBackendBackoffMs) * time.Millisecond
	}
	httpReadTimeout := time.Duration(envInt("KAFSCALE_LFS_PROXY_HTTP_READ_TIMEOUT_SEC", defaultLFSHTTPReadTimeoutSec)) * time.Second
	httpWriteTimeout := time.Duration(envInt("KAFSCALE_LFS_PROXY_HTTP_WRITE_TIMEOUT_SEC", defaultLFSHTTPWriteTimeoutSec)) * time.Second
	httpIdleTimeout := time.Duration(envInt("KAFSCALE_LFS_PROXY_HTTP_IDLE_TIMEOUT_SEC", defaultLFSHTTPIdleTimeoutSec)) * time.Second
	httpHeaderTimeout := time.Duration(envInt("KAFSCALE_LFS_PROXY_HTTP_HEADER_TIMEOUT_SEC", defaultLFSHTTPHeaderTimeoutSec)) * time.Second
	httpMaxHeaderBytes := envInt("KAFSCALE_LFS_PROXY_HTTP_MAX_HEADER_BYTES", defaultLFSHTTPMaxHeaderBytes)
	httpShutdownTimeout := time.Duration(envInt("KAFSCALE_LFS_PROXY_HTTP_SHUTDOWN_TIMEOUT_SEC", defaultLFSHTTPShutdownSec)) * time.Second
	uploadSessionTTL := time.Duration(envInt("KAFSCALE_LFS_PROXY_UPLOAD_SESSION_TTL_SEC", defaultLFSUploadSessionTTLSec)) * time.Second
	topicMaxLength := envInt("KAFSCALE_LFS_PROXY_TOPIC_MAX_LENGTH", defaultLFSTopicMaxLength)
	downloadTTLSec := envInt("KAFSCALE_LFS_PROXY_DOWNLOAD_TTL_SEC", defaultLFSDownloadTTLSec)
	if downloadTTLSec <= 0 {
		downloadTTLSec = defaultLFSDownloadTTLSec
	}

	backendTLSConfig, err := lfsBuildBackendTLSConfig()
	if err != nil {
		return nil, fmt.Errorf("backend tls config: %w", err)
	}
	backendSASLMechanism := strings.TrimSpace(os.Getenv("KAFSCALE_LFS_PROXY_BACKEND_SASL_MECHANISM"))
	backendSASLUsername := strings.TrimSpace(os.Getenv("KAFSCALE_LFS_PROXY_BACKEND_SASL_USERNAME"))
	backendSASLPassword := strings.TrimSpace(os.Getenv("KAFSCALE_LFS_PROXY_BACKEND_SASL_PASSWORD"))
	httpTLSConfig, httpTLSCertFile, httpTLSKeyFile, err := lfsBuildHTTPServerTLSConfig()
	if err != nil {
		return nil, fmt.Errorf("http tls config: %w", err)
	}

	uploader, err := newS3Uploader(ctx, s3Config{
		Bucket:          s3Bucket,
		Region:          s3Region,
		Endpoint:        s3Endpoint,
		PublicEndpoint:  s3PublicURL,
		AccessKeyID:     s3AccessKey,
		SecretAccessKey: s3SecretKey,
		SessionToken:    s3SessionToken,
		ForcePathStyle:  forcePathStyle,
		ChunkSize:       chunkSize,
		KMSKeyARN:       s3KMSKeyARN,
	})
	if err != nil {
		return nil, fmt.Errorf("s3 client init: %w", err)
	}
	credentialLog := logger.With("source", lfsS3CredentialSource(s3AccessKey, s3SecretKey))
	if s3AccessKey != "" && s3SecretKey != "" {
		credentialLog = credentialLog.With("session_token", s3SessionToken != "")
	}
	credentialLog.Info("lfs s3 credentials", "kms_configured", s3KMSKeyARN != "")
	if s3EnsureBucket {
		if err := uploader.EnsureBucket(ctx); err != nil {
			logger.Error("lfs s3 bucket ensure failed", "error", err)
		}
	}

	metrics := newLfsMetrics()

	// Tracker
	backends := splitCSV(os.Getenv("KAFSCALE_LFS_PROXY_BACKENDS"))
	trackerEnabled := lfsEnvBoolDefault("KAFSCALE_LFS_TRACKER_ENABLED", true)
	trackerTopic := lfsEnvOrDefault("KAFSCALE_LFS_TRACKER_TOPIC", defaultTrackerTopic)
	trackerBatchSize := envInt("KAFSCALE_LFS_TRACKER_BATCH_SIZE", defaultTrackerBatchSize)
	trackerFlushMs := envInt("KAFSCALE_LFS_TRACKER_FLUSH_MS", defaultTrackerFlushMs)
	trackerEnsureTopic := lfsEnvBoolDefault("KAFSCALE_LFS_TRACKER_ENSURE_TOPIC", true)
	trackerPartitions := envInt("KAFSCALE_LFS_TRACKER_PARTITIONS", defaultTrackerPartitions)
	trackerReplication := envInt("KAFSCALE_LFS_TRACKER_REPLICATION_FACTOR", defaultTrackerReplication)

	trackerCfg := TrackerConfig{
		Enabled:           trackerEnabled,
		Topic:             trackerTopic,
		Brokers:           backends,
		BatchSize:         trackerBatchSize,
		FlushMs:           trackerFlushMs,
		ProxyID:           proxyID,
		EnsureTopic:       trackerEnsureTopic,
		Partitions:        trackerPartitions,
		ReplicationFactor: trackerReplication,
	}
	tracker, err := NewLfsOpsTracker(ctx, trackerCfg, logger)
	if err != nil {
		logger.Warn("lfs ops tracker init failed, continuing without tracker", "error", err)
		tracker = &LfsOpsTracker{config: trackerCfg, logger: logger}
	}

	m := &lfsModule{
		metadataTimeout:      time.Duration(envInt("KAFSCALE_LFS_PROXY_METADATA_TIMEOUT_MS", defaultLFSMetadataTimeoutMs)) * time.Millisecond,
		logger:               logger,
		s3Uploader:           uploader,
		s3Bucket:             s3Bucket,
		s3Namespace:          s3Namespace,
		maxBlob:              maxBlob,
		chunkSize:            chunkSize,
		checksumAlg:          checksumAlg,
		proxyID:              proxyID,
		metrics:              metrics,
		tracker:              tracker,
		httpAPIKey:           httpAPIKey,
		httpReadTimeout:      httpReadTimeout,
		httpWriteTimeout:     httpWriteTimeout,
		httpIdleTimeout:      httpIdleTimeout,
		httpHeaderTimeout:    httpHeaderTimeout,
		httpMaxHeaderBytes:   httpMaxHeaderBytes,
		httpShutdownTimeout:  httpShutdownTimeout,
		topicMaxLength:       topicMaxLength,
		downloadTTLMax:       time.Duration(downloadTTLSec) * time.Second,
		presignEnabled:       lfsEnvBoolDefault("KAFSCALE_LFS_PROXY_PRESIGN_ENABLED", false),
		dialTimeout:          dialTimeout,
		backendRetries:       backendRetries,
		backendBackoff:       backendBackoff,
		backendTLSConfig:     backendTLSConfig,
		backendSASLMechanism: backendSASLMechanism,
		backendSASLUsername:  backendSASLUsername,
		backendSASLPassword:  backendSASLPassword,
		httpTLSConfig:        httpTLSConfig,
		httpTLSCertFile:      httpTLSCertFile,
		httpTLSKeyFile:       httpTLSKeyFile,
		uploadSessionTTL:     uploadSessionTTL,
		uploadSessions:       make(map[string]*uploadSession),
		backends:             backends,
	}

	m.useSharedUploadSessions()

	// Mark S3 healthy initially and start health check loop
	m.markS3Healthy(true)
	s3HealthInterval := time.Duration(envInt("KAFSCALE_LFS_PROXY_S3_HEALTH_INTERVAL_SEC", defaultLFSS3HealthIntervalSec)) * time.Second
	m.startS3HealthCheck(ctx, s3HealthInterval)

	if m.presignEnabled {
		m.logger.Warn("presign download mode is ENABLED — LFS downloads in presign mode bypass server-side integrity verification. Clients must verify payloads against the envelope checksum. Bare consumption of presigned URLs (e.g. curl) opts out of tamper detection.",
			"flag", "KAFSCALE_LFS_PROXY_PRESIGN_ENABLED")
		go m.runPresignWarningLoop(ctx)
	}

	return m, nil
}

// runPresignWarningLoop logs a recurring warning every 5 minutes while presign
// mode is enabled. This makes the security trade-off visible in long-running
// logs, so operators cannot silently forget they opted out of integrity checks.
func (m *lfsModule) runPresignWarningLoop(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.logger.Warn("presign download mode is ENABLED — clients must verify payloads against envelope checksum",
				"flag", "KAFSCALE_LFS_PROXY_PRESIGN_ENABLED")
		}
	}
}

// rewriteProduceRequest is the integration point called from handleProduceRouting.
// It scans produce records for LFS_BLOB headers, uploads blobs to S3, and
// replaces record values with LFS envelope JSON — all in-place on the parsed
// ProduceRequest struct. Returns true if any records were rewritten, along with
// orphan candidates (S3 objects that should be tracked if the downstream Kafka
// produce fails).
func (m *lfsModule) rewriteProduceRequest(ctx context.Context, header *protocol.RequestHeader, req *protocol.ProduceRequest) (bool, []orphanInfo, error) {
	result, err := m.rewriteProduceRecords(ctx, header, req)
	if err != nil {
		for _, topic := range lfsTopicsFromProduce(req) {
			m.metrics.IncRequests(topic, "error", "lfs")
		}
		return false, nil, err
	}
	if !result.modified {
		return false, nil, nil
	}
	for topic := range result.topics {
		m.metrics.IncRequests(topic, "ok", "lfs")
	}
	m.metrics.ObserveUploadDuration(result.duration)
	m.metrics.AddUploadBytes(result.uploadBytes)
	return true, result.orphans, nil
}

// Shutdown gracefully shuts down the LFS module.
func (m *lfsModule) Shutdown() {
	if m == nil {
		return
	}
	if m.tracker != nil {
		if err := m.tracker.Close(); err != nil {
			m.logger.Warn("lfs tracker close error", "error", err)
		}
	}
}

func (m *lfsModule) markS3Healthy(ok bool) {
	if ok {
		atomic.StoreUint32(&m.s3Healthy, 1)
		return
	}
	atomic.StoreUint32(&m.s3Healthy, 0)
}

func (m *lfsModule) isS3Healthy() bool {
	return atomic.LoadUint32(&m.s3Healthy) == 1
}

func (m *lfsModule) startS3HealthCheck(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = time.Duration(defaultLFSS3HealthIntervalSec) * time.Second
	}
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				err := m.s3Uploader.HeadBucket(ctx)
				wasHealthy := m.isS3Healthy()
				m.markS3Healthy(err == nil)
				if err != nil && wasHealthy {
					m.logger.Warn("lfs s3 health check failed", "error", err)
				} else if err == nil && !wasHealthy {
					m.logger.Info("lfs s3 health check recovered")
				}
			}
		}
	}()
}

const lfsPrefix = "@lfs"

func (m *lfsModule) topicStorageName(ctx context.Context, topic string) (string, error) {
	if m.topicGeneration == nil {
		return topic, nil
	}
	timeout := m.metadataTimeout
	if timeout <= 0 {
		timeout = time.Duration(defaultLFSMetadataTimeoutMs) * time.Millisecond
	}
	lookupCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	gen, err := m.topicGeneration(lookupCtx, topic)
	if err != nil {
		return "", fmt.Errorf("lookup topic generation: %w", err)
	}
	return metadata.TopicStorageName(topic, gen), nil
}

var errLFSGenerationChanged = errors.New("topic generation changed during upload")

func (m *lfsModule) recheckStorageName(ctx context.Context, topic, storageName string) error {
	current, err := m.topicStorageName(ctx, topic)
	if err != nil {
		return err
	}
	if current != storageName {
		return fmt.Errorf("%w: %s is now %s", errLFSGenerationChanged, storageName, current)
	}
	return nil
}

func (m *lfsModule) discardUploads(ctx context.Context, uploads []orphanInfo, reason string) {
	deleteCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	var failed []orphanInfo
	for _, upload := range uploads {
		if err := m.s3Uploader.DeleteObject(deleteCtx, upload.Key); err != nil {
			upload.Reason = reason + "_delete_failed"
			failed = append(failed, upload)
		}
	}
	m.trackOrphans(failed)
}

func (m *lfsModule) objectKeyFor(storageName string) string {
	ns := strings.TrimSpace(m.s3Namespace)
	if ns == "" {
		ns = "default"
	}
	now := time.Now().UTC()
	return fmt.Sprintf("%s/%s/%s/%04d/%02d/%02d/obj-%s", ns, lfsPrefix, storageName, now.Year(), now.Month(), now.Day(), newLFSUUID())
}

func (m *lfsModule) buildObjectKey(ctx context.Context, topic string) (string, error) {
	storage, err := m.topicStorageName(ctx, topic)
	if err != nil {
		return "", err
	}
	return m.objectKeyFor(storage), nil
}

func (m *lfsModule) resolveChecksumAlg(raw string) (lfs.ChecksumAlg, error) {
	if strings.TrimSpace(raw) == "" {
		return lfs.NormalizeChecksumAlg(m.checksumAlg)
	}
	return lfs.NormalizeChecksumAlg(raw)
}

func (m *lfsModule) setCachedBackends(backends []string) {
	if len(backends) == 0 {
		return
	}
	copied := make([]string, len(backends))
	copy(copied, backends)
	m.cacheMu.Lock()
	m.cachedBackends = copied
	m.cacheMu.Unlock()
}

func (m *lfsModule) cachedBackendsSnapshot() []string {
	m.cacheMu.RLock()
	if len(m.cachedBackends) == 0 {
		m.cacheMu.RUnlock()
		return nil
	}
	copied := make([]string, len(m.cachedBackends))
	copy(copied, m.cachedBackends)
	m.cacheMu.RUnlock()
	return copied
}

var errLFSNoBackends = errors.New("no backends available")

func (m *lfsModule) resolveBackends(ctx context.Context) ([]string, error) {
	if len(m.backends) > 0 {
		return m.backends, nil
	}
	if m.discoverBackends == nil {
		if cached := m.cachedBackendsSnapshot(); len(cached) > 0 {
			return cached, nil
		}
		return nil, errLFSNoBackends
	}
	discovered, err := m.discoverBackends(ctx)
	if err == nil {
		if len(discovered) > 0 {
			return discovered, nil
		}
		return nil, errLFSNoBackends
	}
	if m.fallbackBackends != nil {
		if cached := m.fallbackBackends(); len(cached) > 0 {
			return cached, nil
		}
	}
	return nil, fmt.Errorf("%w: %v", errLFSNoBackends, err)
}

// checkBackendsFresh checks the backend cache TTL again right before a record
// is sent, because an upload can take longer than the rest of the TTL.
// Static backends are not limited.
func (m *lfsModule) checkBackendsFresh(ctx context.Context) error {
	if len(m.backends) > 0 || m.backendsUsable == nil || m.backendsUsable(ctx) {
		return nil
	}
	return fmt.Errorf("%w: etcd metadata is older than the backend cache TTL", errLFSNoBackends)
}

func (m *lfsModule) waitForBackends(ctx context.Context, topic string, partition int32) error {
	conn, addr, err := m.connectPartitionBackend(ctx, topic, partition, nil)
	if err != nil {
		return err
	}
	m.releaseBackend(conn, addr)
	return nil
}

type lfsIdleBackend struct {
	conn  net.Conn
	addr  string
	since time.Time
}

const (
	lfsIdleBackendSlots  = 4
	lfsIdleBackendMaxAge = time.Minute
)

func backendConnAlive(conn net.Conn) bool {
	if err := conn.SetReadDeadline(time.Now().Add(time.Millisecond)); err != nil {
		return false
	}
	var one [1]byte
	n, err := conn.Read(one[:])
	_ = conn.SetReadDeadline(time.Time{})
	if n > 0 || err == nil {
		return false
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func (m *lfsModule) releaseBackend(conn net.Conn, addr string) {
	if conn == nil {
		return
	}
	m.idleMu.Lock()
	m.idleBackends = slices.DeleteFunc(m.idleBackends, func(idle lfsIdleBackend) bool {
		if time.Since(idle.since) <= lfsIdleBackendMaxAge {
			return false
		}
		_ = idle.conn.Close()
		return true
	})
	if len(m.idleBackends) < lfsIdleBackendSlots {
		m.idleBackends = append(m.idleBackends, lfsIdleBackend{conn: conn, addr: addr, since: time.Now()})
		m.idleMu.Unlock()
		return
	}
	m.idleMu.Unlock()
	_ = conn.Close()
}

// takeIdleBackend reuses an idle connection only when it goes to one of addrs.
// Idle connections to other brokers stay in the idle set.
func (m *lfsModule) takeIdleBackend(addrs []string) (net.Conn, string) {
	for {
		m.idleMu.Lock()
		index := -1
		for i := len(m.idleBackends) - 1; i >= 0; i-- {
			if slices.Contains(addrs, m.idleBackends[i].addr) {
				index = i
				break
			}
		}
		if index < 0 {
			m.idleMu.Unlock()
			return nil, ""
		}
		idle := m.idleBackends[index]
		m.idleBackends = slices.Delete(m.idleBackends, index, index+1)
		m.idleMu.Unlock()
		if time.Since(idle.since) <= lfsIdleBackendMaxAge && backendConnAlive(idle.conn) {
			return idle.conn, idle.addr
		}
		_ = idle.conn.Close()
	}
}

// connectBackend dials any backend broker for the HTTP API path.
func (m *lfsModule) connectBackend(ctx context.Context) (net.Conn, string, error) {
	return m.connectPartitionBackend(ctx, "", 0, nil)
}

// connectPartitionBackend connects to the broker that owns topic/partition
// when the owner is known, and otherwise to one of the listed brokers. Brokers
// in tried are skipped. With static backends, an owner that cannot be dialed
// is added to tried and a listed broker is used instead, and is skipped for
// lfsUnreachableOwnerTTL.
func (m *lfsModule) connectPartitionBackend(ctx context.Context, topic string, partition int32, tried map[string]bool) (net.Conn, string, error) {
	attempts := m.backendRetries
	if attempts < 1 {
		attempts = 1
	}
	if tried == nil {
		tried = make(map[string]bool)
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			if err := waitBackendRetry(ctx, m.backendBackoff); err != nil {
				return nil, "", err
			}
		}
		backends, err := m.resolveBackends(ctx)
		if err != nil {
			lastErr = err
			continue
		}
		candidates := m.partitionCandidates(ctx, backends, topic, partition, tried)
		if len(candidates) == 0 {
			lastErr = errLFSNoBackends
			continue
		}
		if conn, addr := m.takeIdleBackend(candidates); conn != nil {
			return conn, addr, nil
		}
		index := atomic.AddUint32(&m.rr, 1)
		addr := candidates[int(index)%len(candidates)]
		dialer := net.Dialer{Timeout: m.dialTimeout}
		var conn net.Conn
		var dialErr error
		if m.identityDial != nil {
			conn, dialErr = m.identityDial(authn.WithPrincipal(ctx, authn.LFSPrincipal), addr)
		} else {
			conn, dialErr = dialer.DialContext(ctx, "tcp", addr)
		}
		unlistedOwner := len(m.backends) > 0 && !slices.Contains(m.backends, addr)
		if dialErr != nil {
			lastErr = dialErr
			if unlistedOwner {
				m.markOwnerUnreachable(addr)
				tried[addr] = true
				attempt--
			}
			continue
		}
		if unlistedOwner {
			m.clearOwnerUnreachable(addr)
		}
		wrapped, err := m.wrapBackendTLS(ctx, conn, addr)
		if err != nil {
			_ = conn.Close()
			lastErr = err
			continue
		}
		if err := m.performBackendSASL(ctx, wrapped); err != nil {
			_ = wrapped.Close()
			lastErr = err
			continue
		}
		return wrapped, addr, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if lastErr == nil {
		lastErr = errLFSNoBackends
	}
	return nil, "", lastErr
}

// forwardToBackend writes a frame and reads the response.
func (m *lfsModule) forwardToBackend(ctx context.Context, conn net.Conn, payload []byte, produceTimeout time.Duration) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	closed := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { _ = conn.Close(); close(closed) })
	defer func() {
		if !stop() {
			<-closed
		}
		_ = conn.SetDeadline(time.Time{})
	}()
	ioTimeout := m.dialTimeout
	if ioTimeout <= 0 {
		ioTimeout = defaultLFSDialTimeoutMs * time.Millisecond
	}
	deadline := func(budget time.Duration) time.Time {
		until := time.Now().Add(budget)
		if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(until) {
			return ctxDeadline
		}
		return until
	}
	_ = conn.SetWriteDeadline(deadline(ioTimeout))
	if err := protocol.WriteFrame(conn, payload); err != nil {
		return nil, err
	}
	// The broker may use the entire Produce timeout before replying. Allow
	// that interval plus the I/O budget, independently of the upload/write.
	_ = conn.SetReadDeadline(deadline(produceTimeout + ioTimeout))
	frame, err := protocol.ReadFrame(conn)
	if err != nil {
		return nil, err
	}
	return frame.Payload, nil
}

func (m *lfsModule) trackOrphans(orphans []orphanInfo) {
	if len(orphans) == 0 {
		return
	}
	m.metrics.IncOrphans(len(orphans))
	for _, orphan := range orphans {
		m.logger.Warn("lfs orphaned object", "topic", logSafe(orphan.Topic), "key", logSafe(orphan.Key), "reason", logSafe(orphan.Reason))
		reason := orphan.Reason
		if reason == "" {
			reason = "kafka_produce_failed"
		}
		m.tracker.EmitOrphanDetected(orphan.RequestID, "upload_failure", orphan.Topic, m.s3Bucket, orphan.Key, orphan.RequestID, reason, 0)
	}
}

// Helper functions scoped to the LFS module to avoid collisions with
// identically-named helpers in the existing proxy package.

func newLFSUUID() string {
	return uuid.NewString()
}

func lfsS3CredentialSource(accessKey, secretKey string) string {
	if accessKey != "" && secretKey != "" {
		return "static keys from KAFSCALE_LFS_PROXY_S3_ACCESS_KEY and KAFSCALE_LFS_PROXY_S3_SECRET_KEY"
	}
	return "default AWS credential chain"
}

func lfsEnvBoolDefault(key string, fallback bool) bool {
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

func lfsEnvOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func lfsEnvInt64(key string, fallback int64) int64 {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func lfsTopicsFromProduce(req *protocol.ProduceRequest) []string {
	if req == nil {
		return nil
	}
	seen := make(map[string]struct{}, len(req.Topics))
	out := make([]string, 0, len(req.Topics))
	for _, topic := range req.Topics {
		if _, ok := seen[topic.Topic]; ok {
			continue
		}
		seen[topic.Topic] = struct{}{}
		out = append(out, topic.Topic)
	}
	if len(out) == 0 {
		return []string{"unknown"}
	}
	return out
}
