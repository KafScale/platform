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
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KafScale/platform/v2/pkg/lfs"
	"github.com/KafScale/platform/v2/pkg/protocol"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/twmb/franz-go/pkg/kmsg"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	lfsHeaderTopic       = "X-Kafka-Topic"
	lfsHeaderKey         = "X-Kafka-Key"
	lfsHeaderPartition   = "X-Kafka-Partition"
	lfsHeaderChecksum    = "X-LFS-Checksum"
	lfsHeaderChecksumAlg = "X-LFS-Checksum-Alg"
	lfsHeaderRequestID   = "X-Request-ID"
)

var lfsValidTopicPattern = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

type lfsErrorResponse struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id"`
}

type lfsDownloadRequest struct {
	Bucket         string               `json:"bucket"`
	Key            string               `json:"key"`
	Mode           string               `json:"mode"`
	ExpiresSeconds int                  `json:"expires_seconds"`
	Integrity      *lfsIntegrityRequest `json:"integrity,omitempty"`
}

// lfsIntegrityRequest carries the Kafka-authoritative checksum from the
// consumer's envelope into the proxy. The proxy verifies S3 bytes against this
// value on stream-mode downloads and echoes it back on presign-mode responses.
type lfsIntegrityRequest struct {
	SHA256      string `json:"sha256"`
	ChecksumAlg string `json:"checksum_alg,omitempty"`
	Size        int64  `json:"size,omitempty"`
}

type lfsDownloadResponse struct {
	Mode      string                `json:"mode"`
	URL       string                `json:"url,omitempty"`
	ExpiresAt string                `json:"expires_at,omitempty"`
	Integrity *lfsIntegrityResponse `json:"integrity,omitempty"`
}

// lfsIntegrityResponse is the echoed checksum returned in presign-mode
// responses so client SDKs can verify the downloaded bytes themselves.
type lfsIntegrityResponse struct {
	SHA256      string `json:"sha256"`
	ChecksumAlg string `json:"checksum_alg"`
	Size        int64  `json:"size,omitempty"`
}

type lfsUploadInitRequest struct {
	Topic       string `json:"topic"`
	Key         string `json:"key"`
	Partition   *int32 `json:"partition,omitempty"`
	ContentType string `json:"content_type"`
	SizeBytes   int64  `json:"size_bytes"`
	Checksum    string `json:"checksum,omitempty"`
	ChecksumAlg string `json:"checksum_alg,omitempty"`
}

type lfsUploadInitResponse struct {
	UploadID  string `json:"upload_id"`
	S3Key     string `json:"s3_key"`
	PartSize  int64  `json:"part_size"`
	ExpiresAt string `json:"expires_at"`
}

type lfsUploadPartResponse struct {
	UploadID   string `json:"upload_id"`
	PartNumber int32  `json:"part_number"`
	ETag       string `json:"etag"`
}

type lfsUploadCompleteRequest struct {
	Parts []struct {
		PartNumber int32  `json:"part_number"`
		ETag       string `json:"etag"`
	} `json:"parts"`
}

type uploadSession struct {
	mu               sync.Mutex
	ID               string
	Topic            string
	S3Key            string
	StorageName      string
	UploadID         string
	ContentType      string
	SizeBytes        int64
	KeyBytes         []byte
	Partition        int32
	Checksum         string
	ChecksumAlg      lfs.ChecksumAlg
	CreatedAt        time.Time
	ExpiresAt        time.Time
	PartSize         int64
	NextPart         int32
	TotalUploaded    int64
	PartHashes       map[int32]string
	storeVersion     int
	Publishing       bool
	Discarding       bool
	Parts            map[int32]string
	PartSizes        map[int32]int64
	storeRevision    int64
	storeGuard       *clientv3.Cmp
	operationContext context.Context
	sha256Hasher     lfsHashWriter
	checksumHasher   lfsHashWriter
}

type lfsHashWriter interface {
	Write([]byte) (int, error)
	Sum([]byte) []byte
}

func (m *lfsModule) startHTTPServer(ctx context.Context, addr string) error {
	if m.sharedUploadSessions {
		go m.runUploadSessionSweeper(ctx)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/lfs/produce", m.lfsCORSMiddleware(m.handleHTTPProduce))
	mux.HandleFunc("/lfs/download", m.lfsCORSMiddleware(m.handleHTTPDownload))
	mux.HandleFunc("/lfs/uploads", m.lfsCORSMiddleware(m.handleHTTPUploadInit))
	mux.HandleFunc("/lfs/uploads/", m.lfsCORSMiddleware(m.handleHTTPUploadSession))
	mux.HandleFunc("/swagger", m.lfsHandleSwaggerUI)
	mux.HandleFunc("/swagger/", m.lfsHandleSwaggerUI)
	mux.HandleFunc("/api/openapi.yaml", m.lfsHandleOpenAPISpec)
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadTimeout:       m.httpReadTimeout,
		WriteTimeout:      m.httpWriteTimeout,
		IdleTimeout:       m.httpIdleTimeout,
		ReadHeaderTimeout: m.httpHeaderTimeout,
		MaxHeaderBytes:    m.httpMaxHeaderBytes,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), m.httpShutdownTimeout)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	if err := m.configureHTTPTLSObserver(srv); err != nil {
		return err
	}
	go func() {
		m.logger.Info("lfs http listening", "addr", addr, "tls", m.httpTLSConfig != nil)
		var err error
		if m.httpTLSConfig != nil {
			srv.TLSConfig = m.httpTLSConfig
			err = srv.ListenAndServeTLS(m.httpTLSCertFile, m.httpTLSKeyFile)
		} else {
			err = srv.ListenAndServe()
		}
		if err != nil && err != http.ErrServerClosed {
			m.logger.Warn("lfs http server error", "error", err)
		}
	}()
	return nil
}

func (m *lfsModule) startMetricsServer(ctx context.Context, addr string) {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		m.metrics.WritePrometheus(w)
	})
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadTimeout:       m.httpReadTimeout,
		WriteTimeout:      m.httpWriteTimeout,
		IdleTimeout:       m.httpIdleTimeout,
		ReadHeaderTimeout: m.httpHeaderTimeout,
		MaxHeaderBytes:    m.httpMaxHeaderBytes,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), m.httpShutdownTimeout)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	go func() {
		m.logger.Info("lfs metrics listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			m.logger.Warn("lfs metrics server error", "error", err)
		}
	}()
}

func (m *lfsModule) lfsCORSMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Content-Range, X-Kafka-Topic, X-Kafka-Key, X-Kafka-Partition, X-LFS-Checksum, X-LFS-Checksum-Alg, X-LFS-Size, X-LFS-Mode, X-Request-ID, X-API-Key, Authorization")
		w.Header().Set("Access-Control-Expose-Headers", "X-Request-ID, X-Kafscale-LFS-Checksum, X-Kafscale-LFS-Content-Length")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next(w, r)
	}
}

func (m *lfsModule) handleHTTPProduce(w http.ResponseWriter, r *http.Request) {
	requestID := strings.TrimSpace(r.Header.Get(lfsHeaderRequestID))
	if requestID == "" {
		requestID = newLFSUUID()
	}
	w.Header().Set(lfsHeaderRequestID, requestID)
	if r.Method != http.MethodPost {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if m.httpAPIKey != "" && !m.lfsValidateHTTPAPIKey(r) {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusUnauthorized, "unauthorized", "unauthorized")
		return
	}
	if !m.isS3Healthy() {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusServiceUnavailable, "proxy_not_ready", "proxy not ready")
		return
	}
	topic := strings.TrimSpace(r.Header.Get(lfsHeaderTopic))
	if topic == "" {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "missing_topic", "missing topic")
		return
	}
	if !m.lfsIsValidTopicName(topic) {
		m.lfsWriteHTTPError(w, requestID, topic, http.StatusBadRequest, "invalid_topic", "invalid topic name")
		return
	}

	if !m.authorizeHTTPUpload(w, requestID, topic) {
		return
	}

	var keyBytes []byte
	if keyHeader := strings.TrimSpace(r.Header.Get(lfsHeaderKey)); keyHeader != "" {
		decoded, err := base64.StdEncoding.DecodeString(keyHeader)
		if err != nil {
			m.lfsWriteHTTPError(w, requestID, topic, http.StatusBadRequest, "invalid_key", "invalid key")
			return
		}
		keyBytes = decoded
	}

	partition := int32(0)
	if partitionHeader := strings.TrimSpace(r.Header.Get(lfsHeaderPartition)); partitionHeader != "" {
		parsed, err := strconv.ParseInt(partitionHeader, 10, 32)
		if err != nil {
			m.lfsWriteHTTPError(w, requestID, topic, http.StatusBadRequest, "invalid_partition", "invalid partition")
			return
		}
		partition = int32(parsed)
	}

	checksumHeader := strings.TrimSpace(r.Header.Get(lfsHeaderChecksum))
	checksumAlgHeader := strings.TrimSpace(r.Header.Get(lfsHeaderChecksumAlg))
	alg, err := m.resolveChecksumAlg(checksumAlgHeader)
	if err != nil {
		m.lfsWriteHTTPError(w, requestID, topic, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	if checksumHeader != "" && alg == lfs.ChecksumNone {
		m.lfsWriteHTTPError(w, requestID, topic, http.StatusBadRequest, "invalid_checksum", "checksum provided but checksum algorithm is none")
		return
	}
	storageName, err := m.topicStorageName(r.Context(), topic)
	if err != nil {
		m.lfsWriteHTTPError(w, requestID, topic, http.StatusServiceUnavailable, "metadata_unavailable", err.Error())
		return
	}
	backendConn, backendAddr, err := m.connectPartitionBackend(r.Context(), topic, partition, nil)
	if err != nil {
		m.metrics.IncRequests(topic, "error", "lfs")
		m.lfsWriteHTTPError(w, requestID, topic, http.StatusServiceUnavailable, "backend_unavailable", err.Error())
		return
	}
	defer func() {
		if backendConn != nil {
			_ = backendConn.Close()
		}
	}()
	objectKey := m.objectKeyFor(storageName)
	clientIP := lfsGetClientIP(r)
	contentType := r.Header.Get("Content-Type")

	start := time.Now()
	m.tracker.EmitUploadStarted(requestID, topic, partition, objectKey, contentType, clientIP, "http", r.ContentLength)

	sha256Hex, checksum, checksumAlg, size, err := m.s3Uploader.UploadStream(r.Context(), objectKey, r.Body, m.maxBlob, alg)
	if err != nil {
		m.metrics.IncRequests(topic, "error", "lfs")
		m.metrics.IncS3Errors()
		status, code := lfsStatusForUploadError(err)
		m.tracker.EmitUploadFailed(requestID, topic, objectKey, code, err.Error(), "s3_upload", 0, time.Since(start))
		m.lfsWriteHTTPError(w, requestID, topic, status, code, err.Error())
		return
	}
	if checksumHeader != "" && checksum != "" && !strings.EqualFold(checksumHeader, checksum) {
		if err := m.s3Uploader.DeleteObject(r.Context(), objectKey); err != nil {
			m.trackOrphans([]orphanInfo{{Topic: topic, Key: objectKey, RequestID: requestID, Reason: "kafka_produce_failed"}})
			m.metrics.IncRequests(topic, "error", "lfs")
			m.tracker.EmitUploadFailed(requestID, topic, objectKey, "checksum_mismatch", "checksum mismatch; delete failed", "validation", size, time.Since(start))
			m.lfsWriteHTTPError(w, requestID, topic, http.StatusBadRequest, "checksum_mismatch", "checksum mismatch; delete failed")
			return
		}
		m.metrics.IncRequests(topic, "error", "lfs")
		m.tracker.EmitUploadFailed(requestID, topic, objectKey, "checksum_mismatch", (&lfs.ChecksumError{Expected: checksumHeader, Actual: checksum}).Error(), "validation", size, time.Since(start))
		m.lfsWriteHTTPError(w, requestID, topic, http.StatusBadRequest, "checksum_mismatch", (&lfs.ChecksumError{Expected: checksumHeader, Actual: checksum}).Error())
		return
	}

	if err := m.recheckStorageName(r.Context(), topic, storageName); err != nil {
		m.discardUploads(r.Context(), []orphanInfo{{Topic: topic, Key: objectKey, RequestID: requestID}}, "generation_changed")
		m.metrics.IncRequests(topic, "error", "lfs")
		m.tracker.EmitUploadFailed(requestID, topic, objectKey, "metadata_unavailable", err.Error(), "generation_check", size, time.Since(start))
		m.lfsWriteHTTPError(w, requestID, topic, http.StatusServiceUnavailable, "metadata_unavailable", err.Error())
		return
	}

	env := lfs.Envelope{
		Version:     1,
		Bucket:      m.s3Bucket,
		Key:         objectKey,
		Size:        size,
		SHA256:      sha256Hex,
		Checksum:    checksum,
		ChecksumAlg: checksumAlg,
		ContentType: r.Header.Get("Content-Type"),
		CreatedAt:   time.Now().UTC().Format(time.RFC3339),
		ProxyID:     m.proxyID,
	}
	encoded, err := lfs.EncodeEnvelope(env)
	if err != nil {
		m.metrics.IncRequests(topic, "error", "lfs")
		m.lfsWriteHTTPError(w, requestID, topic, http.StatusInternalServerError, "encode_failed", err.Error())
		return
	}

	record := kmsg.Record{
		TimestampDelta64: 0,
		OffsetDelta:      0,
		Key:              keyBytes,
		Value:            encoded,
	}
	batchBytes := lfsBuildRecordBatch([]kmsg.Record{record})

	produceReq := &kmsg.ProduceRequest{
		Acks:          1,
		TimeoutMillis: lfsProduceTimeoutMillis,
		Topics: []kmsg.ProduceRequestTopic{{
			Topic: topic,
			Partitions: []kmsg.ProduceRequestTopicPartition{{
				Partition: partition,
				Records:   batchBytes,
			}},
		}},
	}

	correlationID := int32(atomic.AddUint32(&m.corrID, 1))
	reqHeader := &protocol.RequestHeader{APIKey: protocol.APIKeyProduce, APIVersion: 9, CorrelationID: correlationID}
	payload, err := lfsEncodeProduceRequest(reqHeader, produceReq)
	if err != nil {
		m.metrics.IncRequests(topic, "error", "lfs")
		m.lfsWriteHTTPError(w, requestID, topic, http.StatusInternalServerError, "encode_failed", err.Error())
		return
	}

	if err := m.checkBackendsFresh(r.Context()); err != nil {
		m.metrics.IncRequests(topic, "error", "lfs")
		m.discardUploads(r.Context(), []orphanInfo{{Topic: topic, Key: objectKey, RequestID: requestID}}, "backend_unavailable")
		m.tracker.EmitUploadFailed(requestID, topic, objectKey, "backend_unavailable", err.Error(), "kafka_produce", size, time.Since(start))
		m.lfsWriteHTTPError(w, requestID, topic, http.StatusServiceUnavailable, "backend_unavailable", err.Error())
		return
	}
	if !backendConnAlive(backendConn) {
		_ = backendConn.Close()
		backendConn, backendAddr, err = m.connectPartitionBackend(r.Context(), topic, partition, nil)
		if err != nil {
			m.metrics.IncRequests(topic, "error", "lfs")
			m.discardUploads(r.Context(), []orphanInfo{{Topic: topic, Key: objectKey, RequestID: requestID}}, "backend_unavailable")
			m.tracker.EmitUploadFailed(requestID, topic, objectKey, "backend_unavailable", err.Error(), "kafka_produce", size, time.Since(start))
			m.lfsWriteHTTPError(w, requestID, topic, http.StatusServiceUnavailable, "backend_unavailable", err.Error())
			return
		}
	}

	offset, backendConn, backendAddr, err := m.produceToPartitionOwner(r.Context(), backendConn, backendAddr, payload, topic, partition, correlationID)
	if errors.Is(err, errLFSProduceNotWritten) {
		m.metrics.IncRequests(topic, "error", "lfs")
		m.discardUploads(r.Context(), []orphanInfo{{Topic: topic, Key: objectKey, RequestID: requestID}}, "backend_unavailable")
		m.tracker.EmitUploadFailed(requestID, topic, objectKey, "backend_unavailable", err.Error(), "kafka_produce", size, time.Since(start))
		m.lfsWriteHTTPError(w, requestID, topic, http.StatusServiceUnavailable, "backend_unavailable", err.Error())
		return
	}
	if err != nil {
		m.metrics.IncRequests(topic, "error", "lfs")
		m.trackOrphans([]orphanInfo{{Topic: topic, Key: objectKey, RequestID: requestID, Reason: "kafka_produce_failed"}})
		m.tracker.EmitUploadFailed(requestID, topic, objectKey, "backend_error", err.Error(), "kafka_produce", size, time.Since(start))
		m.lfsWriteHTTPError(w, requestID, topic, produceHTTPStatus(err), "backend_error", err.Error())
		return
	}

	m.releaseBackend(backendConn, backendAddr)
	backendConn = nil
	m.metrics.IncRequests(topic, "ok", "lfs")
	m.metrics.AddUploadBytes(size)
	m.metrics.ObserveUploadDuration(time.Since(start).Seconds())
	m.tracker.EmitUploadCompleted(requestID, topic, partition, offset, m.s3Bucket, objectKey, size, sha256Hex, checksum, checksumAlg, contentType, time.Since(start))

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(env)
}

func (m *lfsModule) handleHTTPDownload(w http.ResponseWriter, r *http.Request) {
	requestID := strings.TrimSpace(r.Header.Get(lfsHeaderRequestID))
	if requestID == "" {
		requestID = newLFSUUID()
	}
	w.Header().Set(lfsHeaderRequestID, requestID)
	if r.Method != http.MethodPost {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if m.httpAPIKey != "" && !m.lfsValidateHTTPAPIKey(r) {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusUnauthorized, "unauthorized", "unauthorized")
		return
	}
	if !m.isS3Healthy() {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusServiceUnavailable, "proxy_not_ready", "proxy not ready")
		return
	}

	var req lfsDownloadRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "invalid_request", "invalid JSON body")
		return
	}
	req.Bucket = strings.TrimSpace(req.Bucket)
	req.Key = strings.TrimSpace(req.Key)
	if req.Bucket == "" || req.Key == "" {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "invalid_request", "bucket and key required")
		return
	}
	if req.Bucket != m.s3Bucket {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "invalid_bucket", "bucket not allowed")
		return
	}
	if err := m.lfsValidateObjectKey(req.Key); err != nil {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "invalid_key", err.Error())
		return
	}

	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	if mode == "" {
		mode = "stream"
	}
	if mode != "presign" && mode != "stream" {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "invalid_mode", "mode must be presign or stream")
		return
	}

	if mode == "presign" && !m.presignEnabled {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "presign_disabled",
			"presign mode is disabled on this proxy; use mode=stream or set KAFSCALE_LFS_PROXY_PRESIGN_ENABLED=true")
		return
	}

	// The consumer's Kafka envelope is the authoritative source of the
	// checksum. The proxy refuses to serve an object without one — S3 is
	// treated as untrusted storage.
	if req.Integrity == nil || strings.TrimSpace(req.Integrity.SHA256) == "" {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "missing_integrity",
			"integrity.sha256 is required; pass the checksum from the LFS envelope")
		return
	}
	expectedSHA := strings.ToLower(strings.TrimSpace(req.Integrity.SHA256))
	if len(expectedSHA) != sha256.Size*2 {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "invalid_integrity",
			"integrity.sha256 must be a 64-character hex-encoded SHA-256 digest")
		return
	}
	if _, err := hex.DecodeString(expectedSHA); err != nil {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "invalid_integrity",
			"integrity.sha256 must be hex-encoded")
		return
	}
	expectedAlg := strings.ToLower(strings.TrimSpace(req.Integrity.ChecksumAlg))
	if expectedAlg == "" {
		expectedAlg = "sha256"
	}
	if expectedAlg != "sha256" {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "unsupported_checksum_alg",
			"only checksum_alg=sha256 is supported")
		return
	}
	if req.Integrity.Size < 0 {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "invalid_integrity",
			"integrity.size must be non-negative")
		return
	}
	// Size is required for stream mode because the proxy enforces a hard byte
	// cap on the S3 read (defense against attacker-extended payloads from a
	// compromised bucket). Presign mode can do without — the URL it returns
	// carries no proxy-side byte transfer.
	if mode == "stream" && req.Integrity.Size <= 0 {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "missing_integrity_size",
			"integrity.size is required for stream mode; pass the size from the LFS envelope")
		return
	}
	// Upper-bound the client-claimed size against the proxy's configured
	// max-blob ceiling. Without this cap a caller (or a compromised producer
	// upstream) can claim Integrity.Size = TB-scale and force the proxy to
	// allocate that much temp storage per request. Also avoids the
	// expectedSize+1 integer overflow when computing the io.LimitReader cap.
	if mode == "stream" && m.maxBlob > 0 && req.Integrity.Size > m.maxBlob {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "payload_too_large",
			"integrity.size exceeds proxy maximum blob size (KAFSCALE_LFS_PROXY_MAX_BLOB_SIZE)")
		return
	}
	if mode == "stream" && req.Integrity.Size == math.MaxInt64 {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "payload_too_large",
			"integrity.size is too large to verify safely")
		return
	}
	expectedSize := req.Integrity.Size

	clientIP := lfsGetClientIP(r)
	start := time.Now()
	ttlSeconds := 0
	if mode == "presign" {
		ttlSeconds = req.ExpiresSeconds
		if ttlSeconds <= 0 {
			ttlSeconds = int(m.downloadTTLMax.Seconds())
		}
	}
	m.tracker.EmitDownloadRequested(requestID, req.Bucket, req.Key, mode, clientIP, ttlSeconds)

	switch mode {
	case "presign":
		ttl := m.downloadTTLMax
		if req.ExpiresSeconds > 0 {
			requested := time.Duration(req.ExpiresSeconds) * time.Second
			if requested < ttl {
				ttl = requested
			}
		}
		url, err := m.s3Uploader.PresignGetObject(r.Context(), req.Key, ttl)
		if err != nil {
			m.metrics.IncS3Errors()
			m.lfsWriteHTTPError(w, requestID, "", http.StatusBadGateway, "s3_presign_failed", err.Error())
			return
		}
		m.tracker.EmitDownloadCompleted(requestID, req.Key, mode, time.Since(start), 0)

		resp := lfsDownloadResponse{
			Mode:      "presign",
			URL:       url,
			ExpiresAt: time.Now().UTC().Add(ttl).Format(time.RFC3339),
			Integrity: &lfsIntegrityResponse{
				SHA256:      expectedSHA,
				ChecksumAlg: "sha256",
				Size:        expectedSize,
			},
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(resp)
	case "stream":
		m.streamDownloadWithVerify(r, w, requestID, req.Bucket, req.Key, expectedSHA, expectedSize, start)
	}
}

// streamDownloadWithVerify fetches the S3 object, buffers it to a temporary
// file while computing SHA-256, and only begins streaming to the client if
// the hash matches the envelope checksum. On mismatch (or oversize) the
// handler returns 502 with a structured error JSON — no tampered bytes ever
// reach the client.
//
// This is intentionally NOT a stream-and-verify-at-end design. An earlier
// attempt (PR #139, commit c4b230f) tried to stream + verify + truncate on
// mismatch via chunked-transfer framing tricks. Adversarial review showed
// the design was unsound: for any object larger than Go's internal chunk
// buffer the tampered bytes were already on the wire before the abort;
// HTTP intermediaries (nginx-ingress, ALB, CDNs) buffer responses and
// erase the truncation signal; trailer-based signaling is invisible to
// most HTTP client libraries (Python requests, JS fetch, curl --output).
//
// Buffer-then-verify trades latency and temporary disk for an actual
// security guarantee that holds across transports and intermediaries.
// The S3 read is capped at expectedSize+1 via io.LimitReader so a
// compromised bucket cannot exhaust proxy disk by returning a larger
// payload than the envelope declares.
func (m *lfsModule) streamDownloadWithVerify(r *http.Request, w http.ResponseWriter, requestID, bucket, key, expectedSHA string, expectedSize int64, start time.Time) {
	obj, err := m.s3Uploader.GetObject(r.Context(), key)
	if err != nil {
		m.metrics.IncS3Errors()
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadGateway, "s3_get_failed", err.Error())
		return
	}
	defer func() { _ = obj.Body.Close() }()

	tmpFile, err := os.CreateTemp("", "kafscale-lfs-verify-*")
	if err != nil {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusInternalServerError, "temp_storage_failed", err.Error())
		return
	}
	tmpPath := tmpFile.Name()
	defer func() {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
	}()

	// Cap S3 read at expectedSize+1. The +1 lets us detect over-size payloads
	// (a compromised bucket returning more bytes than the envelope declares)
	// without trusting the S3-reported Content-Length.
	sizeLimit := expectedSize + 1
	limited := io.LimitReader(obj.Body, sizeLimit)

	hasher := sha256.New()
	buf := make([]byte, 32*1024)
	var written int64
	for {
		n, readErr := limited.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			nw, writeErr := tmpFile.Write(chunk)
			if writeErr != nil {
				m.logger.Warn("temporary file write failed during verification buffer", "error", writeErr, "bytes", written)
				m.lfsWriteHTTPError(w, requestID, "", http.StatusInternalServerError, "temp_storage_failed", writeErr.Error())
				return
			}
			if nw != len(chunk) {
				m.logger.Warn("temporary file short write during verification buffer", "written", nw, "expected", len(chunk), "bytes", written)
				m.lfsWriteHTTPError(w, requestID, "", http.StatusInternalServerError, "temp_storage_failed", io.ErrShortWrite.Error())
				return
			}
			_, _ = hasher.Write(chunk)
			written += int64(n)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			m.metrics.IncS3Errors()
			m.logger.Warn("S3 read failed during verification buffer", "error", readErr, "bytes", written)
			m.lfsWriteHTTPError(w, requestID, "", http.StatusBadGateway, "s3_get_failed", readErr.Error())
			return
		}
	}

	if written > expectedSize {
		m.logger.Error("LFS download size exceeded envelope — possible bucket compromise",
			"bucket", logSafe(bucket), "key", logSafe(key), "expected_size", expectedSize, "read_at_least", written)
		m.tracker.EmitDownloadIntegrityFailed(requestID, bucket, key, "stream", "sha256", expectedSHA, "", written, expectedSize)
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadGateway, "integrity_failure",
			"S3 object exceeds envelope-declared size; refusing to serve")
		return
	}

	actualSHA := hex.EncodeToString(hasher.Sum(nil))
	if actualSHA != expectedSHA {
		m.logger.Error("LFS download integrity check FAILED — S3 bytes do not match Kafka envelope checksum",
			"bucket", logSafe(bucket), "key", logSafe(key),
			"expected_sha256", logSafe(expectedSHA), "actual_sha256", actualSHA,
			"bytes_read", written)
		m.tracker.EmitDownloadIntegrityFailed(requestID, bucket, key, "stream", "sha256", expectedSHA, actualSHA, written, expectedSize)
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadGateway, "integrity_failure",
			"S3 bytes do not match Kafka envelope SHA-256; refusing to serve")
		return
	}

	// Verified. Stream the temp file to the client with Content-Length set —
	// the bytes are now provably authentic, so a complete Content-Length-N
	// response is correct.
	if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusInternalServerError, "temp_storage_failed", err.Error())
		return
	}
	contentType := "application/octet-stream"
	if obj.ContentType != nil && *obj.ContentType != "" {
		contentType = *obj.ContentType
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Length", strconv.FormatInt(written, 10))
	w.Header().Set("X-Kafscale-LFS-Checksum", "sha256="+actualSHA)
	w.Header().Set("X-Kafscale-LFS-Content-Length", strconv.FormatInt(written, 10))
	w.WriteHeader(http.StatusOK)
	if _, err := io.Copy(w, tmpFile); err != nil {
		m.logger.Warn("download stream to client failed after verification", "error", err)
	}
	m.tracker.EmitDownloadCompleted(requestID, key, "stream", time.Since(start), written)
}

func (m *lfsModule) handleHTTPUploadInit(w http.ResponseWriter, r *http.Request) {
	requestID := strings.TrimSpace(r.Header.Get(lfsHeaderRequestID))
	if requestID == "" {
		requestID = newLFSUUID()
	}
	w.Header().Set(lfsHeaderRequestID, requestID)
	if r.Method != http.MethodPost {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if m.httpAPIKey != "" && !m.lfsValidateHTTPAPIKey(r) {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusUnauthorized, "unauthorized", "unauthorized")
		return
	}
	if !m.isS3Healthy() {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusServiceUnavailable, "proxy_not_ready", "proxy not ready")
		return
	}

	var req lfsUploadInitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "invalid_request", "invalid JSON body")
		return
	}

	req.Topic = strings.TrimSpace(req.Topic)
	req.ContentType = strings.TrimSpace(req.ContentType)
	req.Checksum = strings.TrimSpace(req.Checksum)
	req.ChecksumAlg = strings.TrimSpace(req.ChecksumAlg)
	if req.Topic == "" {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "missing_topic", "missing topic")
		return
	}
	if !m.lfsIsValidTopicName(req.Topic) {
		m.lfsWriteHTTPError(w, requestID, req.Topic, http.StatusBadRequest, "invalid_topic", "invalid topic name")
		return
	}
	if req.ContentType == "" {
		m.lfsWriteHTTPError(w, requestID, req.Topic, http.StatusBadRequest, "missing_content_type", "content_type required")
		return
	}
	if req.SizeBytes <= 0 {
		m.lfsWriteHTTPError(w, requestID, req.Topic, http.StatusBadRequest, "invalid_size", "size_bytes must be > 0")
		return
	}
	if m.maxBlob > 0 && req.SizeBytes > m.maxBlob {
		m.lfsWriteHTTPError(w, requestID, req.Topic, http.StatusBadRequest, "payload_too_large", "payload exceeds max size")
		return
	}

	if !m.authorizeHTTPUpload(w, requestID, req.Topic) {
		return
	}

	if m.sharedUploadSessions && m.uploadSessionClient == nil {
		m.writeUploadSessionError(w, requestID, errUploadSessionStoreUnavailable)
		return
	}
	keyBytes := []byte(nil)
	if req.Key != "" {
		decoded, err := base64.StdEncoding.DecodeString(req.Key)
		if err != nil {
			m.lfsWriteHTTPError(w, requestID, req.Topic, http.StatusBadRequest, "invalid_key", "invalid key")
			return
		}
		keyBytes = decoded
	}

	partition := int32(0)
	if req.Partition != nil {
		partition = *req.Partition
		if partition < 0 {
			m.lfsWriteHTTPError(w, requestID, req.Topic, http.StatusBadRequest, "invalid_partition", "invalid partition")
			return
		}
	}

	alg, err := m.resolveChecksumAlg(req.ChecksumAlg)
	if err != nil {
		m.lfsWriteHTTPError(w, requestID, req.Topic, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	if req.Checksum != "" && alg == lfs.ChecksumNone {
		m.lfsWriteHTTPError(w, requestID, req.Topic, http.StatusBadRequest, "invalid_checksum", "checksum provided but checksum algorithm is none")
		return
	}

	storageName, err := m.topicStorageName(r.Context(), req.Topic)
	if err != nil {
		m.lfsWriteHTTPError(w, requestID, req.Topic, http.StatusServiceUnavailable, "metadata_unavailable", err.Error())
		return
	}
	if err := m.waitForBackends(r.Context(), req.Topic, partition); err != nil {
		m.lfsWriteHTTPError(w, requestID, req.Topic, http.StatusServiceUnavailable, "backend_unavailable", err.Error())
		return
	}
	objectKey := m.objectKeyFor(storageName)
	uploadID, err := m.s3Uploader.StartMultipartUpload(r.Context(), objectKey, req.ContentType)
	if err != nil {
		m.metrics.IncS3Errors()
		m.lfsWriteHTTPError(w, requestID, req.Topic, http.StatusBadGateway, "s3_upload_failed", err.Error())
		return
	}
	m.logger.Info("http chunked upload init", "requestId", logSafe(requestID), "topic", logSafe(req.Topic), "s3Key", logSafe(objectKey), "uploadId", logSafe(uploadID), "sizeBytes", req.SizeBytes, "partSize", m.chunkSize)

	partSize := normalizeChunkSize(m.chunkSize)
	session := &uploadSession{
		ID:           newLFSUUID(),
		Topic:        req.Topic,
		S3Key:        objectKey,
		StorageName:  storageName,
		UploadID:     uploadID,
		ContentType:  req.ContentType,
		SizeBytes:    req.SizeBytes,
		KeyBytes:     keyBytes,
		Partition:    partition,
		Checksum:     req.Checksum,
		ChecksumAlg:  alg,
		CreatedAt:    time.Now().UTC(),
		ExpiresAt:    time.Now().UTC().Add(m.uploadSessionTTL),
		PartSize:     partSize,
		NextPart:     1,
		Parts:        make(map[int32]string),
		PartSizes:    make(map[int32]int64),
		sha256Hasher: sha256.New(),
	}
	if alg != lfs.ChecksumNone {
		if alg == lfs.ChecksumSHA256 {
			session.checksumHasher = session.sha256Hasher
		} else if h, err := lfs.NewChecksumHasher(alg); err == nil {
			session.checksumHasher = h
		} else if err != nil {
			m.lfsWriteHTTPError(w, requestID, req.Topic, http.StatusBadRequest, "invalid_checksum", err.Error())
			return
		}
	}

	if err := m.saveUploadSession(r.Context(), session); err != nil {
		cleanupCtx, cancel := m.uploadSessionCleanupContext(r.Context())
		defer cancel()
		if abortErr := m.abortMultipartIgnoringMissing(cleanupCtx, objectKey, uploadID); abortErr != nil {
			m.logger.Warn("multipart abort after session save failure failed", "requestId", logSafe(requestID), "s3Key", logSafe(objectKey), "error", abortErr)
		}
		m.writeUploadSessionError(w, requestID, err)
		return
	}
	m.tracker.EmitUploadStarted(requestID, req.Topic, partition, objectKey, req.ContentType, lfsGetClientIP(r), "http-chunked", req.SizeBytes)

	resp := lfsUploadInitResponse{
		UploadID:  session.ID,
		S3Key:     session.S3Key,
		PartSize:  session.PartSize,
		ExpiresAt: session.ExpiresAt.Format(time.RFC3339),
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

func (m *lfsModule) handleHTTPUploadSession(w http.ResponseWriter, r *http.Request) {
	requestID := strings.TrimSpace(r.Header.Get(lfsHeaderRequestID))
	if requestID == "" {
		requestID = newLFSUUID()
	}
	w.Header().Set(lfsHeaderRequestID, requestID)
	if m.httpAPIKey != "" && !m.lfsValidateHTTPAPIKey(r) {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusUnauthorized, "unauthorized", "unauthorized")
		return
	}
	if !m.isS3Healthy() {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusServiceUnavailable, "proxy_not_ready", "proxy not ready")
		return
	}

	path := strings.TrimPrefix(r.URL.Path, "/lfs/uploads/")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		m.lfsWriteHTTPError(w, requestID, "", http.StatusNotFound, "not_found", "not found")
		return
	}
	uploadID := parts[0]

	switch {
	case len(parts) == 1 && r.Method == http.MethodDelete:
		m.handleHTTPUploadAbort(w, r, requestID, uploadID)
		return
	case len(parts) == 2 && parts[1] == "complete" && r.Method == http.MethodPost:
		m.handleHTTPUploadComplete(w, r, requestID, uploadID)
		return
	case len(parts) == 3 && parts[1] == "parts" && r.Method == http.MethodPut:
		partNum, err := strconv.ParseInt(parts[2], 10, 32)
		if err != nil || partNum <= 0 || partNum > math.MaxInt32 {
			m.lfsWriteHTTPError(w, requestID, "", http.StatusBadRequest, "invalid_part", "invalid part number")
			return
		}
		m.handleHTTPUploadPart(w, r, requestID, uploadID, int32(partNum))
		return
	default:
		m.lfsWriteHTTPError(w, requestID, "", http.StatusNotFound, "not_found", "not found")
		return
	}
}

func (m *lfsModule) handleHTTPUploadPart(w http.ResponseWriter, r *http.Request, requestID, sessionID string, partNumber int32) {
	session, unlock, err := m.acquireUploadSession(r.Context(), sessionID)
	if err != nil {
		m.writeUploadSessionError(w, requestID, err)
		return
	}
	defer unlock()
	if session.operationContext != nil {
		r = r.WithContext(session.operationContext)
	}

	if !m.authorizeMultipartUpload(r.Context(), w, requestID, session) {
		return
	}

	if !m.checkUploadSessionActive(r.Context(), w, requestID, session) {
		return
	}
	if !m.checkUploadSessionVersion(r.Context(), w, requestID, session) {
		return
	}
	if time.Now().UTC().After(session.ExpiresAt) {
		if err := m.discardMultipartUpload(r.Context(), session); err != nil {
			m.logger.Warn("expired multipart upload cleanup failed", "requestId", logSafe(requestID), "uploadId", logSafe(sessionID), "error", err)
		}
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusGone, "upload_expired", "upload session expired")
		return
	}

	etag, received := session.Parts[partNumber]
	if !received && partNumber != session.NextPart {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusConflict, "out_of_order", "part out of order")
		return
	}

	limit := session.PartSize + 1
	body, err := io.ReadAll(io.LimitReader(r.Body, limit))
	if err != nil {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "invalid_part", err.Error())
		return
	}
	if int64(len(body)) == 0 {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "invalid_part", "empty part")
		return
	}
	if int64(len(body)) > session.PartSize {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "invalid_part", "part too large")
		return
	}
	if !received && session.TotalUploaded+int64(len(body)) > session.SizeBytes {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "invalid_part", "part exceeds declared size")
		return
	}
	if !received && session.TotalUploaded+int64(len(body)) < session.SizeBytes && int64(len(body)) < minMultipartChunkSize {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "invalid_part", "part too small")
		return
	}

	digest := sha256.Sum256(body)
	bodySHA := hex.EncodeToString(digest[:])
	if session.PartHashes == nil {
		session.PartHashes = make(map[int32]string)
	}
	expected := session.PartHashes[partNumber]
	if expected != "" && expected != bodySHA {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusConflict, "part_conflict", "retry a part with exactly the same bytes")
		return
	}
	if received {
		resp := lfsUploadPartResponse{UploadID: sessionID, PartNumber: partNumber, ETag: etag}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(resp)
		return
	}
	if expected == "" {
		// Commit the immutable body identity before an S3 request can escape. A
		// timed-out request and all retries can now write only the same bytes.
		session.PartHashes[partNumber] = bodySHA
		if err := m.saveUploadSession(r.Context(), session); err != nil {
			m.writeUploadSessionError(w, requestID, err)
			return
		}
	}

	etag, err = m.s3Uploader.UploadPart(r.Context(), session.S3Key, session.UploadID, partNumber, body)
	if err != nil {
		m.metrics.IncS3Errors()
		m.tracker.EmitUploadFailed(requestID, session.Topic, session.S3Key, "s3_upload_failed", err.Error(), "upload_part", session.TotalUploaded, 0)
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadGateway, "s3_upload_failed", err.Error())
		return
	}
	if _, err := session.sha256Hasher.Write(body); err != nil {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "hash_error", err.Error())
		return
	}
	if session.checksumHasher != nil && session.checksumHasher != session.sha256Hasher {
		if _, err := session.checksumHasher.Write(body); err != nil {
			m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "hash_error", err.Error())
			return
		}
	}

	m.logger.Info("http chunked upload part stored", "requestId", logSafe(requestID), "uploadId", logSafe(sessionID), "part", partNumber, "etag", logSafe(etag), "bytes", len(body))

	session.Parts[partNumber] = etag
	session.PartSizes[partNumber] = int64(len(body))
	session.TotalUploaded += int64(len(body))
	session.NextPart++
	if err := m.saveUploadSession(r.Context(), session); err != nil {
		m.writeUploadSessionError(w, requestID, err)
		return
	}

	resp := lfsUploadPartResponse{UploadID: sessionID, PartNumber: partNumber, ETag: etag}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

func (m *lfsModule) handleHTTPUploadComplete(w http.ResponseWriter, r *http.Request, requestID, sessionID string) {
	session, unlock, err := m.acquireUploadSession(r.Context(), sessionID)
	if err != nil {
		m.writeUploadSessionError(w, requestID, err)
		return
	}
	defer unlock()
	if session.operationContext != nil {
		r = r.WithContext(session.operationContext)
	}

	if !m.authorizeMultipartUpload(r.Context(), w, requestID, session) {
		return
	}

	if !m.checkUploadSessionActive(r.Context(), w, requestID, session) {
		return
	}
	if !m.checkUploadSessionVersion(r.Context(), w, requestID, session) {
		return
	}
	if time.Now().UTC().After(session.ExpiresAt) {
		if err := m.discardMultipartUpload(r.Context(), session); err != nil {
			m.logger.Warn("expired multipart upload cleanup failed", "requestId", logSafe(requestID), "uploadId", logSafe(sessionID), "error", err)
		}
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusGone, "upload_expired", "upload session expired")
		return
	}
	if session.TotalUploaded != session.SizeBytes {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "incomplete_upload", "not all bytes uploaded")
		return
	}

	var req lfsUploadCompleteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "invalid_request", "invalid JSON body")
		return
	}
	if len(req.Parts) == 0 {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "invalid_request", "parts required")
		return
	}

	if len(req.Parts) != len(session.Parts) {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "invalid_part", "include every uploaded part exactly once in order")
		return
	}
	completed := make([]types.CompletedPart, 0, len(req.Parts))
	for i, part := range req.Parts {
		if part.PartNumber != int32(i+1) {
			m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "invalid_part", "include every uploaded part exactly once in order")
			return
		}
		etag, ok := session.Parts[part.PartNumber]
		if !ok || etag == "" || part.ETag == "" || etag != part.ETag {
			m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "invalid_part", "part etag mismatch")
			return
		}
		completed = append(completed, types.CompletedPart{
			ETag:       aws.String(part.ETag),
			PartNumber: aws.Int32(part.PartNumber),
		})
	}

	shaHex := hex.EncodeToString(session.sha256Hasher.Sum(nil))
	checksum := ""
	if session.ChecksumAlg != lfs.ChecksumNone {
		if session.ChecksumAlg == lfs.ChecksumSHA256 {
			checksum = shaHex
		} else if session.checksumHasher != nil {
			checksum = hex.EncodeToString(session.checksumHasher.Sum(nil))
		}
	}
	if session.Checksum != "" && checksum != "" && !strings.EqualFold(session.Checksum, checksum) {
		if err := m.discardMultipartUpload(r.Context(), session); err != nil {
			m.logger.Warn("checksum mismatch cleanup failed", "requestId", logSafe(requestID), "error", err)
		}
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadRequest, "checksum_mismatch", "checksum mismatch")
		return
	}

	completeErr := m.s3Uploader.CompleteMultipartUpload(r.Context(), session.S3Key, session.UploadID, completed)
	if isMissingMultipartUpload(completeErr) {
		completeErr = m.recoverCompletedMultipart(r.Context(), session)
	}
	if err := completeErr; err != nil {
		m.metrics.IncS3Errors()
		m.tracker.EmitUploadFailed(requestID, session.Topic, session.S3Key, "s3_upload_failed", err.Error(), "upload_complete", session.TotalUploaded, 0)
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadGateway, "s3_upload_failed", err.Error())
		return
	}
	m.logger.Info("http chunked upload completed", "requestId", logSafe(requestID), "uploadId", logSafe(sessionID), "parts", len(completed), "bytes", session.TotalUploaded)

	if err := m.recheckStorageName(r.Context(), session.Topic, session.StorageName); err != nil {
		if cleanupErr := m.discardMultipartUpload(r.Context(), session); cleanupErr != nil {
			m.logger.Warn("generation change cleanup failed", "error", cleanupErr)
		}
		m.tracker.EmitUploadFailed(requestID, session.Topic, session.S3Key, "metadata_unavailable", err.Error(), "generation_check", session.TotalUploaded, 0)
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusServiceUnavailable, "metadata_unavailable", err.Error())
		return
	}

	env := lfs.Envelope{
		Version:     1,
		Bucket:      m.s3Bucket,
		Key:         session.S3Key,
		Size:        session.TotalUploaded,
		SHA256:      shaHex,
		Checksum:    checksum,
		ChecksumAlg: string(session.ChecksumAlg),
		ContentType: session.ContentType,
		CreatedAt:   time.Now().UTC().Format(time.RFC3339),
		ProxyID:     m.proxyID,
	}
	encoded, err := lfs.EncodeEnvelope(env)
	if err != nil {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusInternalServerError, "encode_failed", err.Error())
		return
	}

	record := kmsg.Record{
		TimestampDelta64: 0,
		OffsetDelta:      0,
		Key:              session.KeyBytes,
		Value:            encoded,
	}
	batchBytes := lfsBuildRecordBatch([]kmsg.Record{record})

	produceReq := &kmsg.ProduceRequest{
		Acks:          1,
		TimeoutMillis: lfsProduceTimeoutMillis,
		Topics: []kmsg.ProduceRequestTopic{{
			Topic: session.Topic,
			Partitions: []kmsg.ProduceRequestTopicPartition{{
				Partition: session.Partition,
				Records:   batchBytes,
			}},
		}},
	}

	correlationID := int32(atomic.AddUint32(&m.corrID, 1))
	reqHeader := &protocol.RequestHeader{APIKey: protocol.APIKeyProduce, APIVersion: 9, CorrelationID: correlationID}
	payload, err := lfsEncodeProduceRequest(reqHeader, produceReq)
	if err != nil {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusInternalServerError, "encode_failed", err.Error())
		return
	}

	wasPublishing := session.Publishing
	backendConn, backendAddr, err := m.connectPartitionBackend(r.Context(), session.Topic, session.Partition, nil)
	var offset int64
	if err == nil {
		// Reserve the possibility of publication before any Kafka bytes escape.
		// Subsequent owners must preserve this blob after an ambiguous result.
		session.Publishing = true
		if saveErr := m.saveUploadSession(r.Context(), session); saveErr != nil {
			_ = backendConn.Close()
			m.writeUploadSessionError(w, requestID, saveErr)
			return
		}
		offset, backendConn, backendAddr, err = m.produceToPartitionOwner(r.Context(), backendConn, backendAddr, payload, session.Topic, session.Partition, correlationID)
	} else {
		err = errors.Join(errLFSProduceNotWritten, err)
	}
	if errors.Is(err, errLFSProduceNotWritten) {
		// Clearing a new reservation is safe only when this attempt certainly
		// wrote nothing and no earlier request may have published.
		if !wasPublishing {
			session.Publishing = false
		}
		if cleanupErr := m.discardMultipartUpload(r.Context(), session); cleanupErr != nil {
			m.logger.Warn("backend failure cleanup failed", "error", cleanupErr)
		}
		m.tracker.EmitUploadFailed(requestID, session.Topic, session.S3Key, "backend_unavailable", err.Error(), "kafka_produce", session.TotalUploaded, 0)
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusServiceUnavailable, "backend_unavailable", err.Error())
		return
	}
	if err != nil {
		_ = backendConn.Close()
		m.trackOrphans([]orphanInfo{{Topic: session.Topic, Key: session.S3Key, RequestID: requestID, Reason: "kafka_produce_failed"}})
		m.tracker.EmitUploadFailed(requestID, session.Topic, session.S3Key, "backend_error", err.Error(), "kafka_produce", session.TotalUploaded, 0)
		m.lfsWriteHTTPError(w, requestID, session.Topic, produceHTTPStatus(err), "backend_error", err.Error())
		return
	}

	m.releaseBackend(backendConn, backendAddr)
	m.metrics.IncRequests(session.Topic, "ok", "lfs")
	m.metrics.AddUploadBytes(session.TotalUploaded)
	m.tracker.EmitUploadCompleted(requestID, session.Topic, session.Partition, offset, m.s3Bucket, session.S3Key, session.TotalUploaded, shaHex, checksum, string(session.ChecksumAlg), session.ContentType, 0)

	m.dropUploadSession(context.WithoutCancel(r.Context()), requestID, session)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(env)
}

func (m *lfsModule) handleHTTPUploadAbort(w http.ResponseWriter, r *http.Request, requestID, sessionID string) {
	session, unlock, err := m.acquireUploadSession(r.Context(), sessionID)
	if err != nil {
		m.writeUploadSessionError(w, requestID, err)
		return
	}
	defer unlock()
	if session.operationContext != nil {
		r = r.WithContext(session.operationContext)
	}
	if err := m.discardMultipartUpload(r.Context(), session); err != nil {
		m.lfsWriteHTTPError(w, requestID, session.Topic, http.StatusBadGateway, "abort_failed", "multipart abort failed; retry the request")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (m *lfsModule) lfsStoreUploadSession(session *uploadSession) {
	if session == nil {
		return
	}
	m.uploadMu.Lock()
	defer m.uploadMu.Unlock()
	m.lfsCleanupUploadSessionsLocked()
	m.uploadSessions[session.ID] = session
}

func (m *lfsModule) lfsGetUploadSession(id string) (*uploadSession, bool) {
	m.uploadMu.Lock()
	defer m.uploadMu.Unlock()
	m.lfsCleanupUploadSessionsLocked()
	session, ok := m.uploadSessions[id]
	return session, ok
}

func (m *lfsModule) lfsDeleteUploadSession(id string) {
	m.uploadMu.Lock()
	defer m.uploadMu.Unlock()
	delete(m.uploadSessions, id)
}

func (m *lfsModule) lfsCleanupUploadSessionsLocked() {
	now := time.Now().UTC()
	for id, session := range m.uploadSessions {
		if session.ExpiresAt.Before(now) {
			delete(m.uploadSessions, id)
		}
	}
}

func lfsStatusForUploadError(err error) (int, string) {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "exceeds max"):
		return http.StatusBadRequest, "payload_too_large"
	case strings.Contains(msg, "empty upload"):
		return http.StatusBadRequest, "empty_upload"
	case strings.Contains(msg, "s3 key required"):
		return http.StatusBadRequest, "invalid_key"
	case strings.Contains(msg, "reader required"):
		return http.StatusBadRequest, "invalid_reader"
	default:
		return http.StatusBadGateway, "s3_upload_failed"
	}
}

func (m *lfsModule) lfsWriteHTTPError(w http.ResponseWriter, requestID, topic string, status int, code, message string) {
	if topic != "" {
		m.logger.Warn("lfs http failed", "status", status, "code", logSafe(code), "requestId", logSafe(requestID), "topic", logSafe(topic), "error", logSafe(message))
	} else {
		m.logger.Warn("lfs http failed", "status", status, "code", logSafe(code), "requestId", logSafe(requestID), "error", logSafe(message))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(lfsErrorResponse{
		Code:      code,
		Message:   message,
		RequestID: requestID,
	})
}

func (m *lfsModule) lfsValidateHTTPAPIKey(r *http.Request) bool {
	if r == nil {
		return false
	}
	key := strings.TrimSpace(r.Header.Get("X-API-Key"))
	if key == "" {
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
			key = strings.TrimSpace(auth[len("bearer "):])
		}
	}
	if key == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(key), []byte(m.httpAPIKey)) == 1
}

func (m *lfsModule) lfsValidateObjectKey(key string) error {
	if strings.HasPrefix(key, "/") {
		return errors.New("key must be relative")
	}
	if strings.Contains(key, "..") {
		return errors.New("key must not contain '..'")
	}
	ns := strings.TrimSpace(m.s3Namespace)
	if ns == "" {
		ns = "default"
	}
	if !strings.HasPrefix(key, ns+"/") {
		return errors.New("key outside namespace")
	}
	rest := strings.TrimPrefix(key, ns+"/")
	if strings.HasPrefix(rest, lfsPrefix+"/") && len(rest) > len(lfsPrefix)+1 {
		return nil
	}
	parts := strings.SplitN(rest, "/", 3)
	if len(parts) == 3 && lfsValidTopicPattern.MatchString(parts[0]) && parts[1] == "lfs" && parts[2] != "" {
		return nil
	}
	return errors.New("key must start with <namespace>/@lfs/ or <namespace>/<topic>/lfs/")
}

func (m *lfsModule) lfsIsValidTopicName(topic string) bool {
	if len(topic) == 0 || len(topic) > m.topicMaxLength {
		return false
	}
	return lfsValidTopicPattern.MatchString(topic)
}

func lfsGetClientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		if idx := strings.Index(xff, ","); idx > 0 {
			return strings.TrimSpace(xff[:idx])
		}
		return strings.TrimSpace(xff)
	}
	if xri := r.Header.Get("X-Real-IP"); xri != "" {
		return strings.TrimSpace(xri)
	}
	host, _, found := strings.Cut(r.RemoteAddr, ":")
	if found {
		return host
	}
	return r.RemoteAddr
}
