// Copyright 2025, 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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

package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadDefaults(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\n")
	path := writeTempConfig(t, data)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.Server.Listen == "" || cfg.Server.MetricsListen == "" {
		t.Fatalf("expected server defaults")
	}
	if cfg.Query.DefaultLimit == 0 || cfg.Query.MaxUnbounded == 0 {
		t.Fatalf("expected query defaults")
	}
	if cfg.Query.MaxScanBytes == 0 || cfg.Query.MaxDecompressedBytes != 1<<30 || cfg.Query.MaxScanSegments == 0 || cfg.Query.MaxRows == 0 || cfg.Query.TimeoutSeconds == 0 {
		t.Fatalf("expected query guardrail defaults, got %+v", cfg.Query)
	}
	if cfg.Query.MaxConcurrent == 0 || cfg.Query.QueueSize == 0 || cfg.Query.QueueTimeoutSec == 0 {
		t.Fatalf("expected query queue defaults")
	}
	if cfg.Metadata.Snapshot.Key == "" {
		t.Fatalf("expected snapshot key default")
	}
	if cfg.DiscoveryCache.TTLSeconds == 0 || cfg.DiscoveryCache.MaxEntries == 0 || cfg.DiscoveryCache.VerifiedMaxEntries != 100000 || cfg.DiscoveryCache.CheckConcurrency != 16 {
		t.Fatalf("expected discovery cache defaults")
	}
	if cfg.Manifest.Key == "" || cfg.Manifest.TTLSeconds == 0 {
		t.Fatalf("expected manifest defaults")
	}
	if cfg.Manifest.BuildLeaseTTLSeconds == 0 {
		t.Fatalf("expected manifest lease default")
	}
	if cfg.TimeIndex.KeySuffix == "" {
		t.Fatalf("expected time index defaults")
	}
	if cfg.TimeIndex.BuildLeaseTTLSeconds == 0 {
		t.Fatalf("expected time index lease default")
	}
	if cfg.ResultCache.TTLSeconds == 0 || cfg.ResultCache.MaxEntries == 0 || cfg.ResultCache.MaxRows == 0 {
		t.Fatalf("expected result cache defaults")
	}
	if cfg.Proxy.Listen == "" || cfg.Proxy.MaxConnections == 0 {
		t.Fatalf("expected proxy defaults")
	}
	if cfg.Proxy.CacheTTLSeconds == 0 || cfg.Proxy.CacheMaxEntries == 0 {
		t.Fatalf("expected proxy cache defaults")
	}
}

func TestLoadEnvOverrides(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\n")
	path := writeTempConfig(t, data)
	t.Setenv("KAFSQL_SERVER_LISTEN", ":5555")
	t.Setenv("KAFSQL_QUERY_DEFAULT_LIMIT", "123")
	t.Setenv("KAFSQL_METADATA_SNAPSHOT_KEY", "/custom/snapshot")
	t.Setenv("KAFSQL_DISCOVERY_CACHE_TTL_SECONDS", "25")
	t.Setenv("KAFSQL_DISCOVERY_CACHE_MAX_ENTRIES", "500")
	t.Setenv("KAFSQL_DISCOVERY_CACHE_VERIFIED_MAX_ENTRIES", "-1")
	t.Setenv("KAFSQL_DISCOVERY_CACHE_CHECK_CONCURRENCY", "4")
	t.Setenv("KAFSQL_MANIFEST_ENABLED", "true")
	t.Setenv("KAFSQL_MANIFEST_KEY", "manifests/segments.json")
	t.Setenv("KAFSQL_MANIFEST_TTL_SECONDS", "45")
	t.Setenv("KAFSQL_MANIFEST_BUILD_MAX_SEGMENTS", "55")
	t.Setenv("KAFSQL_MANIFEST_BUILD_MAX_BYTES", "999")
	t.Setenv("KAFSQL_MANIFEST_BUILD_LEASE_TTL_SECONDS", "200")
	t.Setenv("KAFSQL_TIME_INDEX_ENABLED", "true")
	t.Setenv("KAFSQL_TIME_INDEX_SUFFIX", ".timeindex")
	t.Setenv("KAFSQL_TIME_INDEX_BUILD_MAX_SEGMENTS", "7")
	t.Setenv("KAFSQL_TIME_INDEX_BUILD_MAX_BYTES", "1234")
	t.Setenv("KAFSQL_TIME_INDEX_BUILD_LEASE_TTL_SECONDS", "180")
	t.Setenv("KAFSQL_QUERY_MAX_DECOMPRESSED_BYTES", "4096")
	t.Setenv("KAFSQL_QUERY_MAX_SCAN_BYTES", "2048")
	t.Setenv("KAFSQL_QUERY_MAX_SCAN_SEGMENTS", "12")
	t.Setenv("KAFSQL_QUERY_MAX_ROWS", "345")
	t.Setenv("KAFSQL_QUERY_TIMEOUT_SECONDS", "17")
	t.Setenv("KAFSQL_QUERY_MAX_CONCURRENT", "7")
	t.Setenv("KAFSQL_QUERY_QUEUE_SIZE", "9")
	t.Setenv("KAFSQL_QUERY_QUEUE_TIMEOUT_SECONDS", "3")
	t.Setenv("KAFSQL_PROXY_LISTEN", ":6432")
	t.Setenv("KAFSQL_PROXY_UPSTREAMS", "kafsql-0:5432,kafsql-1:5432")
	t.Setenv("KAFSQL_PROXY_MAX_CONNECTIONS", "55")
	t.Setenv("KAFSQL_PROXY_CACHE_TTL_SECONDS", "15")
	t.Setenv("KAFSQL_PROXY_CACHE_MAX_ENTRIES", "500")
	t.Setenv("KAFSQL_PROXY_ACL_ALLOW", "orders,shipments-*")
	t.Setenv("KAFSQL_PROXY_ACL_DENY", "payments")
	t.Setenv("KAFSQL_RESULT_CACHE_TTL_SECONDS", "12")
	t.Setenv("KAFSQL_RESULT_CACHE_MAX_ENTRIES", "9")
	t.Setenv("KAFSQL_RESULT_CACHE_MAX_ROWS", "111")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.Server.Listen != ":5555" {
		t.Fatalf("expected server listen override, got %q", cfg.Server.Listen)
	}
	if cfg.Query.DefaultLimit != 123 {
		t.Fatalf("expected default limit override, got %d", cfg.Query.DefaultLimit)
	}
	if cfg.Metadata.Snapshot.Key != "/custom/snapshot" {
		t.Fatalf("expected snapshot key override, got %q", cfg.Metadata.Snapshot.Key)
	}
	if cfg.DiscoveryCache.TTLSeconds != 25 || cfg.DiscoveryCache.MaxEntries != 500 || cfg.DiscoveryCache.VerifiedMaxEntries != -1 || cfg.DiscoveryCache.CheckConcurrency != 4 {
		t.Fatalf("expected discovery cache overrides, got %+v", cfg.DiscoveryCache)
	}
	if !cfg.Manifest.Enabled || cfg.Manifest.Key != "manifests/segments.json" || cfg.Manifest.TTLSeconds != 45 {
		t.Fatalf("expected manifest overrides, got %+v", cfg.Manifest)
	}
	if cfg.Manifest.BuildMaxSegments != 55 || cfg.Manifest.BuildMaxBytes != 999 {
		t.Fatalf("expected manifest build overrides, got %+v", cfg.Manifest)
	}
	if cfg.Manifest.BuildLeaseTTLSeconds != 200 {
		t.Fatalf("expected manifest lease override, got %+v", cfg.Manifest)
	}
	if !cfg.TimeIndex.Enabled || cfg.TimeIndex.KeySuffix != ".timeindex" {
		t.Fatalf("expected time index overrides, got %+v", cfg.TimeIndex)
	}
	if cfg.TimeIndex.BuildMaxSegments != 7 || cfg.TimeIndex.BuildMaxBytes != 1234 {
		t.Fatalf("expected time index build overrides, got %+v", cfg.TimeIndex)
	}
	if cfg.TimeIndex.BuildLeaseTTLSeconds != 180 {
		t.Fatalf("expected time index lease override, got %+v", cfg.TimeIndex)
	}
	if cfg.Query.MaxScanBytes != 2048 || cfg.Query.MaxDecompressedBytes != 4096 || cfg.Query.MaxScanSegments != 12 || cfg.Query.MaxRows != 345 || cfg.Query.TimeoutSeconds != 17 {
		t.Fatalf("expected query guardrail overrides, got %+v", cfg.Query)
	}
	if cfg.Query.MaxConcurrent != 7 || cfg.Query.QueueSize != 9 || cfg.Query.QueueTimeoutSec != 3 {
		t.Fatalf("expected query queue overrides, got %+v", cfg.Query)
	}
	if cfg.Proxy.Listen != ":6432" || cfg.Proxy.MaxConnections != 55 {
		t.Fatalf("expected proxy overrides, got %+v", cfg.Proxy)
	}
	if len(cfg.Proxy.Upstreams) != 2 || cfg.Proxy.Upstreams[0] != "kafsql-0:5432" {
		t.Fatalf("expected proxy upstream overrides, got %+v", cfg.Proxy.Upstreams)
	}
	if len(cfg.Proxy.ACL.Allow) != 2 || cfg.Proxy.ACL.Allow[0] != "orders" || cfg.Proxy.ACL.Deny[0] != "payments" {
		t.Fatalf("expected proxy ACL overrides, got %+v", cfg.Proxy.ACL)
	}
	if cfg.Proxy.CacheTTLSeconds != 15 || cfg.Proxy.CacheMaxEntries != 500 {
		t.Fatalf("expected proxy cache overrides, got %+v", cfg.Proxy)
	}
	if cfg.ResultCache.TTLSeconds != 12 || cfg.ResultCache.MaxEntries != 9 || cfg.ResultCache.MaxRows != 111 {
		t.Fatalf("expected result cache overrides, got %+v", cfg.ResultCache)
	}
}

func TestSchemaValidation(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\nmetadata:\n  topics:\n    - name: orders\n      schema:\n        columns:\n          - name: amount\n            type: decimal\n            path: $.amount\n")
	path := writeTempConfig(t, data)
	if _, err := Load(path); err == nil {
		t.Fatalf("expected schema validation error")
	}
}

func writeTempConfig(t *testing.T, data []byte) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func TestLoadFromEnvOnly(t *testing.T) {
	t.Setenv("KAFSQL_S3_BUCKET", "env-bucket")
	t.Setenv("KAFSQL_METADATA_DISCOVERY", "s3")
	cfg, err := LoadFromFlag(filepath.Join(t.TempDir(), "missing.yaml"), false)
	if err != nil {
		t.Fatalf("env-only load: %v", err)
	}
	if cfg.S3.Bucket != "env-bucket" || cfg.Metadata.Discovery != "s3" || cfg.Server.Listen != ":5432" {
		t.Fatalf("cfg = %+v", cfg)
	}
	if _, err := LoadFromFlag(filepath.Join(t.TempDir(), "missing.yaml"), true); err == nil {
		t.Fatal("an explicit -config path that does not exist must fail")
	}
	if _, err := Load(""); err != nil {
		t.Fatalf("Load with no path: %v", err)
	}
}

func TestLoadServerTLSAndAuthFromEnv(t *testing.T) {
	t.Setenv("KAFSQL_S3_BUCKET", "b")
	t.Setenv("KAFSQL_SERVER_TLS_CERT_FILE", "/tls/tls.crt")
	t.Setenv("KAFSQL_SERVER_TLS_KEY_FILE", "/tls/tls.key")
	t.Setenv("KAFSQL_PROXY_TLS_CERT_FILE", "/ptls/tls.crt")
	t.Setenv("KAFSQL_PROXY_TLS_KEY_FILE", "/ptls/tls.key")
	t.Setenv("KAFSQL_SERVER_AUTH_USERNAME", "reader")
	t.Setenv("KAFSQL_SERVER_AUTH_PASSWORD", "from-env")
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.TLS != (TLSConfig{CertFile: "/tls/tls.crt", KeyFile: "/tls/tls.key"}) || cfg.Proxy.TLS != (TLSConfig{CertFile: "/ptls/tls.crt", KeyFile: "/ptls/tls.key"}) {
		t.Fatalf("tls = %+v %+v", cfg.Server.TLS, cfg.Proxy.TLS)
	}
	if cfg.Server.Auth != (AuthConfig{Username: "reader", Password: "from-env"}) {
		t.Fatalf("auth = %+v", cfg.Server.Auth)
	}
}

func TestLoadRejectsIncompleteTLSAndAuth(t *testing.T) {
	cases := map[string]string{
		"server cert only": "s3:\n  bucket: b\nserver:\n  tls:\n    cert_file: /c\n",
		"proxy key only":   "s3:\n  bucket: b\nproxy:\n  tls:\n    key_file: /k\n",
		"user no password": "s3:\n  bucket: b\nserver:\n  auth:\n    username: reader\n",
	}
	for name, body := range cases {
		if _, err := Load(writeTempConfig(t, []byte(body))); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestLoadProxyUpstreamTLSFromEnv(t *testing.T) {
	t.Setenv("KAFSQL_S3_BUCKET", "b")
	cfg, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Proxy.UpstreamTLS || cfg.Proxy.UpstreamCAFile != "" {
		t.Fatalf("upstream tls must be off by default: %+v", cfg.Proxy)
	}
	t.Setenv("KAFSQL_PROXY_UPSTREAM_TLS", "true")
	t.Setenv("KAFSQL_PROXY_UPSTREAM_CA_FILE", "/etc/kafsql/upstream-ca/ca.crt")
	cfg, err = Load("")
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Proxy.UpstreamTLS || cfg.Proxy.UpstreamCAFile != "/etc/kafsql/upstream-ca/ca.crt" {
		t.Fatalf("upstream tls = %+v", cfg.Proxy)
	}
}

func TestLoadRejectsAnUnreadableUpstreamTLSSetting(t *testing.T) {
	t.Setenv("KAFSQL_S3_BUCKET", "b")
	t.Setenv("KAFSQL_PROXY_UPSTREAM_TLS", "yes please")
	if _, err := Load(""); err == nil {
		t.Fatal("a value that is not a boolean must fail instead of turning upstream TLS off")
	}
	t.Setenv("KAFSQL_PROXY_UPSTREAM_TLS", "false")
	t.Setenv("KAFSQL_PROXY_UPSTREAM_CA_FILE", "/etc/kafsql/upstream-ca/ca.crt")
	if _, err := Load(""); err == nil {
		t.Fatal("a CA file without upstream TLS must fail")
	}
}

func TestSegmentReadKeysHaveDefaultsAndEnvOverrides(t *testing.T) {
	path := writeTempConfig(t, []byte("s3:\n  bucket: test-bucket\n"))
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Query.ReadConcurrency != 8 || cfg.Query.MaxParallelReads != 32 || cfg.SegmentCache.MaxBytes != 256<<20 || cfg.SegmentCache.MaxSegmentBytes != 32<<20 {
		t.Fatalf("defaults: read_concurrency %d, max_parallel_reads %d, max_bytes %d, max_segment_bytes %d", cfg.Query.ReadConcurrency, cfg.Query.MaxParallelReads, cfg.SegmentCache.MaxBytes, cfg.SegmentCache.MaxSegmentBytes)
	}
	t.Setenv("KAFSQL_QUERY_READ_CONCURRENCY", "6")
	t.Setenv("KAFSQL_QUERY_MAX_PARALLEL_READS", "9")
	t.Setenv("KAFSQL_SEGMENT_CACHE_MAX_BYTES", "-1")
	t.Setenv("KAFSQL_SEGMENT_CACHE_MAX_SEGMENT_BYTES", "2048")
	cfg, err = Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Query.ReadConcurrency != 6 || cfg.Query.MaxParallelReads != 9 || cfg.SegmentCache.MaxBytes != -1 || cfg.SegmentCache.MaxSegmentBytes != 2048 {
		t.Fatalf("env: read_concurrency %d, max_parallel_reads %d, max_bytes %d, max_segment_bytes %d", cfg.Query.ReadConcurrency, cfg.Query.MaxParallelReads, cfg.SegmentCache.MaxBytes, cfg.SegmentCache.MaxSegmentBytes)
	}
}
