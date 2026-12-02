// Copyright 2025 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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

	"gopkg.in/yaml.v3"
)

func TestLoad(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\n  namespace: dev\niceberg:\n  catalog:\n    type: rest\n    uri: http://catalog\ndiscovery:\n  mode: auto\netcd:\n  endpoints:\n    - http://etcd:2379\nschema:\n  mode: \"off\"\nmappings:\n  - topic: orders\n    table: prod.orders\n")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	if cfg.S3.Bucket != "test-bucket" {
		t.Fatalf("unexpected bucket: %s", cfg.S3.Bucket)
	}
}

func TestLoadDefaultsOffsetsBackend(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\niceberg:\n  catalog:\n    type: rest\n    uri: http://catalog\netcd:\n  endpoints:\n    - http://etcd:2379\nschema:\n  mode: \"off\"\nmappings:\n  - topic: orders\n    table: prod.orders\n")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.Offsets.Backend != "etcd" {
		t.Fatalf("expected offsets backend etcd, got %q", cfg.Offsets.Backend)
	}
	if cfg.Offsets.LeaseTTLSeconds != 30 {
		t.Fatalf("expected default lease ttl 30, got %d", cfg.Offsets.LeaseTTLSeconds)
	}
	if cfg.Offsets.KeyPrefix != "processors" {
		t.Fatalf("expected default key prefix processors, got %q", cfg.Offsets.KeyPrefix)
	}
	if cfg.Processor.PollIntervalSeconds != 5 {
		t.Fatalf("expected default poll interval 5, got %d", cfg.Processor.PollIntervalSeconds)
	}
	if cfg.Processor.MaxDecompressedBytes != 1<<30 {
		t.Fatalf("expected default decompressed budget 1GiB, got %d", cfg.Processor.MaxDecompressedBytes)
	}
	if cfg.Mappings[0].Mode != "append" {
		t.Fatalf("expected default mapping mode append, got %q", cfg.Mappings[0].Mode)
	}
}

func TestLoadRequiresEtcdEndpointsForOffsets(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\niceberg:\n  catalog:\n    type: rest\n    uri: http://catalog\nschema:\n  mode: \"off\"\nmappings:\n  - topic: orders\n    table: prod.orders\n")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error when etcd endpoints are missing")
	}
}

func TestLoadRejectsInvalidMappingMode(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\niceberg:\n  catalog:\n    type: rest\n    uri: http://catalog\netcd:\n  endpoints:\n    - http://etcd:2379\nschema:\n  mode: \"off\"\nmappings:\n  - topic: orders\n    table: prod.orders\n    mode: overwrite\n")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for invalid mapping mode")
	}
}

func TestLoadDefaultsSchemaSourceFromColumns(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\niceberg:\n  catalog:\n    type: rest\n    uri: http://catalog\netcd:\n  endpoints:\n    - http://etcd:2379\nschema:\n  mode: \"off\"\nmappings:\n  - topic: orders\n    table: prod.orders\n    schema:\n      columns:\n        - name: order_id\n          type: long\n")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.Mappings[0].Schema.Source != "mapping" {
		t.Fatalf("expected schema source mapping, got %q", cfg.Mappings[0].Schema.Source)
	}
}

func TestLoadDefaultsSchemaSourceFromRegistry(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\niceberg:\n  catalog:\n    type: rest\n    uri: http://catalog\netcd:\n  endpoints:\n    - http://etcd:2379\nschema:\n  mode: \"off\"\n  registry:\n    base_url: http://schemas\nmappings:\n  - topic: orders\n    table: prod.orders\n")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.Mappings[0].Schema.Source != "registry" {
		t.Fatalf("expected schema source registry, got %q", cfg.Mappings[0].Schema.Source)
	}
}

func TestLoadRejectsInvalidSchemaColumnType(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\niceberg:\n  catalog:\n    type: rest\n    uri: http://catalog\netcd:\n  endpoints:\n    - http://etcd:2379\nschema:\n  mode: \"off\"\nmappings:\n  - topic: orders\n    table: prod.orders\n    schema:\n      columns:\n        - name: order_id\n          type: uuid\n")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for invalid column type")
	}
}

func TestLoadRejectsRegistrySourceWithoutBaseURL(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\niceberg:\n  catalog:\n    type: rest\n    uri: http://catalog\netcd:\n  endpoints:\n    - http://etcd:2379\nschema:\n  mode: \"off\"\nmappings:\n  - topic: orders\n    table: prod.orders\n    schema:\n      source: registry\n")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for schema.source=registry without base_url")
	}
}

func TestLoadRejectsInvalidLfsMode(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\niceberg:\n  catalog:\n    type: rest\n    uri: http://catalog\netcd:\n  endpoints:\n    - http://etcd:2379\nschema:\n  mode: \"off\"\nmappings:\n  - topic: orders\n    table: prod.orders\n    lfs:\n      mode: nope\n")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for invalid lfs mode")
	}
}

func TestLoadRejectsHybridWithoutMaxInlineSize(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\niceberg:\n  catalog:\n    type: rest\n    uri: http://catalog\netcd:\n  endpoints:\n    - http://etcd:2379\nschema:\n  mode: \"off\"\nmappings:\n  - topic: orders\n    table: prod.orders\n    lfs:\n      mode: hybrid\n")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for hybrid without max_inline_size")
	}
}

func TestLoadDefaultsLfsConfig(t *testing.T) {
	data := []byte("s3:\n  bucket: test-bucket\niceberg:\n  catalog:\n    type: rest\n    uri: http://catalog\netcd:\n  endpoints:\n    - http://etcd:2379\nschema:\n  mode: \"off\"\nmappings:\n  - topic: orders\n    table: prod.orders\n")
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.Mappings[0].Lfs.Mode != "off" {
		t.Fatalf("expected lfs mode off, got %q", cfg.Mappings[0].Lfs.Mode)
	}
	if cfg.Mappings[0].Lfs.ResolveConcurrency != 4 {
		t.Fatalf("expected default resolve_concurrency 4, got %d", cfg.Mappings[0].Lfs.ResolveConcurrency)
	}
	if !cfg.Mappings[0].Lfs.ChecksumEnabled() {
		t.Fatalf("expected checksum enabled by default")
	}
}

func writeR2Config(t *testing.T, token string) string {
	t.Helper()
	data := []byte("s3:\n  bucket: test-bucket\niceberg:\n  catalog:\n    type: rest\n    uri: https://catalog.cloudflarestorage.com/acct/test-bucket\n    token: " + token + "\n    manages_locations: true\n  warehouse: acct_test-bucket\netcd:\n  endpoints:\n    - http://etcd:2379\nmappings:\n  - topic: orders\n    table: kafscale.orders\n")
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadCatalogTokenFromEnv(t *testing.T) {
	t.Setenv(CatalogTokenEnv, "env-token")
	cfg, err := Load(writeR2Config(t, `""`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Iceberg.Catalog.Token != "env-token" {
		t.Fatalf("token = %q", cfg.Iceberg.Catalog.Token)
	}
	if !cfg.Iceberg.Catalog.ManagesLocations {
		t.Fatal("manages_locations not read")
	}
}

func TestLoadCatalogTokenEnvOverridesFile(t *testing.T) {
	t.Setenv(CatalogTokenEnv, "env-token")
	cfg, err := Load(writeR2Config(t, "file-token"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Iceberg.Catalog.Token != "env-token" {
		t.Fatalf("token = %q", cfg.Iceberg.Catalog.Token)
	}
}

func TestLoadCatalogTokenFromFileWithoutEnv(t *testing.T) {
	t.Setenv(CatalogTokenEnv, "")
	cfg, err := Load(writeR2Config(t, "file-token"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Iceberg.Catalog.Token != "file-token" {
		t.Fatalf("token = %q", cfg.Iceberg.Catalog.Token)
	}
	if cfg.Iceberg.Catalog.ManagesLocations != true {
		t.Fatal("manages_locations not read")
	}
}

func loadChartConfigWithoutColumns(t *testing.T, doc map[string]any) Config {
	t.Helper()
	mapping := doc["mappings"].([]any)[0].(map[string]any)
	delete(mapping["schema"].(map[string]any), "columns")
	data, err := yaml.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func readYAML(t *testing.T, path string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestChartConfigMappingWithoutColumnsDoesNotUseARegistry(t *testing.T) {
	chart := filepath.Join("..", "..", "deploy", "helm", "iceberg-processor")
	values := readYAML(t, filepath.Join(chart, "values.yaml"))
	sources := map[string]map[string]any{
		"values.yaml config": values["config"].(map[string]any),
		"config/config.yaml": readYAML(t, filepath.Join(chart, "config", "config.yaml")),
	}
	for name, doc := range sources {
		t.Run(name, func(t *testing.T) {
			cfg := loadChartConfigWithoutColumns(t, doc)
			if cfg.Schema.Registry.BaseURL != "" || cfg.Mappings[0].Schema.Source != "none" {
				t.Fatalf("base_url=%q source=%q, want no registry for a mapping without columns", cfg.Schema.Registry.BaseURL, cfg.Mappings[0].Schema.Source)
			}
		})
	}
}

func TestLoadProcessorDecompressedBudgetFromEnv(t *testing.T) {
	t.Setenv("KAFSCALE_ICEBERG_PROCESSOR_MAX_DECOMPRESSED_BYTES", "8192")
	data := []byte("s3:\n  bucket: test-bucket\niceberg:\n  catalog:\n    type: rest\n    uri: http://catalog\netcd:\n  endpoints:\n    - http://etcd:2379\nschema:\n  mode: \"off\"\nmappings:\n  - topic: orders\n    table: prod.orders\n")
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Processor.MaxDecompressedBytes != 8192 {
		t.Fatalf("got %d, want 8192", cfg.Processor.MaxDecompressedBytes)
	}
}
