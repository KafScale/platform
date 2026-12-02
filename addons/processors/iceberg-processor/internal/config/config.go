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
	"fmt"
	"os"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// Config defines the processor configuration schema.
type Config struct {
	S3        S3Config        `yaml:"s3"`
	Iceberg   IcebergConfig   `yaml:"iceberg"`
	Discovery DiscoveryConfig `yaml:"discovery"`
	Etcd      EtcdConfig      `yaml:"etcd"`
	Schema    SchemaConfig    `yaml:"schema"`
	Mappings  []Mapping       `yaml:"mappings"`
	Offsets   OffsetConfig    `yaml:"offsets"`
	Processor ProcessorConfig `yaml:"processor"`
}

type S3Config struct {
	Bucket    string `yaml:"bucket"`
	Namespace string `yaml:"namespace"`
	Endpoint  string `yaml:"endpoint"`
	Region    string `yaml:"region"`
	PathStyle bool   `yaml:"path_style"`
}

type OffsetConfig struct {
	Backend         string `yaml:"backend"`
	LeaseTTLSeconds int    `yaml:"lease_ttl_seconds"`
	KeyPrefix       string `yaml:"key_prefix"`
}

type ProcessorConfig struct {
	PollIntervalSeconds  int   `yaml:"poll_interval_seconds"`
	MaxDecompressedBytes int64 `yaml:"max_decompressed_bytes"`
}

type DiscoveryConfig struct {
	Mode string `yaml:"mode"`
}

type EtcdConfig struct {
	Endpoints []string `yaml:"endpoints"`
	Username  string   `yaml:"username"`
	Password  string   `yaml:"password"`
}

type SchemaConfig struct {
	Mode     string         `yaml:"mode"`
	Registry RegistryConfig `yaml:"registry"`
}

type RegistryConfig struct {
	BaseURL        string `yaml:"base_url"`
	TimeoutSeconds int    `yaml:"timeout_seconds"`
	CacheSeconds   int    `yaml:"cache_seconds"`
}

type Mapping struct {
	Topic               string              `yaml:"topic"`
	Table               string              `yaml:"table"`
	Mode                string              `yaml:"mode"`
	CreateTableIfAbsent bool                `yaml:"create_table_if_missing"`
	Schema              MappingSchemaConfig `yaml:"schema"`
	Lfs                 LfsConfig           `yaml:"lfs"`
}

type MappingSchemaConfig struct {
	Source            string   `yaml:"source"`
	Columns           []Column `yaml:"columns"`
	AllowTypeWidening bool     `yaml:"allow_type_widening"`
}

type Column struct {
	Name     string `yaml:"name"`
	Type     string `yaml:"type"`
	Required bool   `yaml:"required"`
}

type LfsConfig struct {
	Mode               string `yaml:"mode"`
	MaxInlineSize      int64  `yaml:"max_inline_size"`
	StoreMetadata      bool   `yaml:"store_metadata"`
	ValidateChecksum   *bool  `yaml:"validate_checksum"`
	ResolveConcurrency int    `yaml:"resolve_concurrency"`
}

type IcebergConfig struct {
	Catalog   CatalogConfig `yaml:"catalog"`
	Warehouse string        `yaml:"warehouse"`
}

type CatalogConfig struct {
	Type             string `yaml:"type"`
	URI              string `yaml:"uri"`
	Token            string `yaml:"token"`
	Username         string `yaml:"username"`
	Password         string `yaml:"password"`
	ManagesLocations bool   `yaml:"manages_locations"`
}

const CatalogTokenEnv = "KAFSCALE_ICEBERG_CATALOG_TOKEN"

func Load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse config: %w", err)
	}

	if token := envString(CatalogTokenEnv); token != nil {
		cfg.Iceberg.Catalog.Token = *token
	}
	if cfg.S3.Bucket == "" {
		return Config{}, fmt.Errorf("s3.bucket is required")
	}
	if cfg.Iceberg.Catalog.Type == "" {
		return Config{}, fmt.Errorf("iceberg.catalog.type is required")
	}
	if cfg.Iceberg.Catalog.URI == "" {
		return Config{}, fmt.Errorf("iceberg.catalog.uri is required")
	}
	if cfg.Discovery.Mode == "" {
		cfg.Discovery.Mode = "auto"
	}
	if cfg.Schema.Mode == "" {
		cfg.Schema.Mode = "off"
	}
	if cfg.Offsets.Backend == "" {
		cfg.Offsets.Backend = "etcd"
	}
	if cfg.Offsets.LeaseTTLSeconds == 0 {
		cfg.Offsets.LeaseTTLSeconds = 30
	}
	if cfg.Offsets.KeyPrefix == "" {
		cfg.Offsets.KeyPrefix = "processors"
	}
	if cfg.Processor.PollIntervalSeconds == 0 {
		cfg.Processor.PollIntervalSeconds = 5
	}
	if cfg.Processor.MaxDecompressedBytes == 0 {
		cfg.Processor.MaxDecompressedBytes = 1 << 30
	}
	if v := envInt64("KAFSCALE_ICEBERG_PROCESSOR_MAX_DECOMPRESSED_BYTES"); v != nil {
		cfg.Processor.MaxDecompressedBytes = *v
	}
	if cfg.Schema.Mode != "off" && cfg.Schema.Registry.BaseURL == "" {
		return Config{}, fmt.Errorf("schema.registry.base_url is required when schema.mode is enabled")
	}
	if cfg.Offsets.Backend == "etcd" && len(cfg.Etcd.Endpoints) == 0 {
		return Config{}, fmt.Errorf("etcd.endpoints is required for offsets.backend=etcd")
	}
	applyLfsEnvOverrides(&cfg)
	for i, mapping := range cfg.Mappings {
		if mapping.Topic == "" {
			return Config{}, fmt.Errorf("mappings[%d].topic is required", i)
		}
		if mapping.Table == "" {
			return Config{}, fmt.Errorf("mappings[%d].table is required", i)
		}
		if mapping.Mode == "" {
			mapping.Mode = "append"
		}
		if mapping.Mode != "append" {
			return Config{}, fmt.Errorf("mappings[%d].mode must be append", i)
		}
		applyLfsDefaults(&mapping)
		if err := validateLfsConfig(mapping.Lfs, i); err != nil {
			return Config{}, err
		}
		if mapping.Schema.Source == "" {
			if len(mapping.Schema.Columns) > 0 {
				mapping.Schema.Source = "mapping"
			} else if cfg.Schema.Registry.BaseURL != "" {
				mapping.Schema.Source = "registry"
			} else {
				mapping.Schema.Source = "none"
			}
		}
		switch mapping.Schema.Source {
		case "mapping":
			if len(mapping.Schema.Columns) == 0 {
				return Config{}, fmt.Errorf("mappings[%d].schema.columns is required for schema.source=mapping", i)
			}
			for cIdx, col := range mapping.Schema.Columns {
				if col.Name == "" {
					return Config{}, fmt.Errorf("mappings[%d].schema.columns[%d].name is required", i, cIdx)
				}
				if col.Type == "" {
					return Config{}, fmt.Errorf("mappings[%d].schema.columns[%d].type is required", i, cIdx)
				}
				if !isSupportedColumnType(col.Type) {
					return Config{}, fmt.Errorf("mappings[%d].schema.columns[%d].type %q is not supported", i, cIdx, col.Type)
				}
			}
		case "registry":
			if cfg.Schema.Registry.BaseURL == "" {
				return Config{}, fmt.Errorf("schema.registry.base_url is required for schema.source=registry")
			}
		case "none":
		default:
			return Config{}, fmt.Errorf("mappings[%d].schema.source %q is not supported", i, mapping.Schema.Source)
		}
		cfg.Mappings[i] = mapping
	}

	return cfg, nil
}

func (l LfsConfig) ChecksumEnabled() bool {
	if l.ValidateChecksum == nil {
		return true
	}
	return *l.ValidateChecksum
}

func applyLfsDefaults(mapping *Mapping) {
	if mapping.Lfs.Mode == "" {
		mapping.Lfs.Mode = "off"
	}
	if mapping.Lfs.ResolveConcurrency == 0 {
		mapping.Lfs.ResolveConcurrency = 4
	}
	if mapping.Lfs.ValidateChecksum == nil {
		value := true
		mapping.Lfs.ValidateChecksum = &value
	}
}

func validateLfsConfig(lfsCfg LfsConfig, idx int) error {
	switch lfsCfg.Mode {
	case "off", "resolve", "reference", "skip", "hybrid":
	default:
		return fmt.Errorf("mappings[%d].lfs.mode %q is not supported", idx, lfsCfg.Mode)
	}
	if lfsCfg.Mode == "hybrid" && lfsCfg.MaxInlineSize <= 0 {
		return fmt.Errorf("mappings[%d].lfs.max_inline_size must be > 0 for mode=hybrid", idx)
	}
	if lfsCfg.ResolveConcurrency < 0 {
		return fmt.Errorf("mappings[%d].lfs.resolve_concurrency must be >= 0", idx)
	}
	return nil
}

func applyLfsEnvOverrides(cfg *Config) {
	mode := envString("KAFSCALE_ICEBERG_LFS_MODE")
	maxInline := envInt64("KAFSCALE_ICEBERG_LFS_MAX_INLINE_SIZE")
	storeMetadata := envBool("KAFSCALE_ICEBERG_LFS_STORE_METADATA")
	validateChecksum := envBool("KAFSCALE_ICEBERG_LFS_VALIDATE_CHECKSUM")
	resolveConcurrency := envInt("KAFSCALE_ICEBERG_LFS_RESOLVE_CONCURRENCY")
	for i := range cfg.Mappings {
		if mode != nil {
			cfg.Mappings[i].Lfs.Mode = *mode
		}
		if maxInline != nil {
			cfg.Mappings[i].Lfs.MaxInlineSize = *maxInline
		}
		if storeMetadata != nil {
			cfg.Mappings[i].Lfs.StoreMetadata = *storeMetadata
		}
		if validateChecksum != nil {
			cfg.Mappings[i].Lfs.ValidateChecksum = validateChecksum
		}
		if resolveConcurrency != nil {
			cfg.Mappings[i].Lfs.ResolveConcurrency = *resolveConcurrency
		}
	}
}

func envString(key string) *string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return nil
	}
	return &value
}

func envBool(key string) *bool {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return nil
	}
	return &parsed
}

func envInt64(key string) *int64 {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return nil
	}
	return &parsed
}

func envInt(key string) *int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return nil
	}
	return &parsed
}

func isSupportedColumnType(value string) bool {
	switch strings.ToLower(value) {
	case "boolean", "int", "long", "float", "double", "string", "binary", "timestamp", "date":
		return true
	default:
		return false
	}
}
