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

package sink

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/config"
)

func TestIcebergWriteSmoke(t *testing.T) {
	catalogURI := os.Getenv("ICEBERG_PROCESSOR_CATALOG_URI")
	if catalogURI == "" {
		t.Skip("ICEBERG_PROCESSOR_CATALOG_URI not set")
	}
	catalogType := os.Getenv("ICEBERG_PROCESSOR_CATALOG_TYPE")
	if catalogType == "" {
		catalogType = "rest"
	}
	warehouse := os.Getenv("ICEBERG_PROCESSOR_WAREHOUSE")
	if warehouse == "" {
		t.Skip("ICEBERG_PROCESSOR_WAREHOUSE not set")
	}

	cfg := config.Config{
		Iceberg: config.IcebergConfig{
			Catalog: config.CatalogConfig{
				Type:  catalogType,
				URI:   catalogURI,
				Token: os.Getenv("ICEBERG_PROCESSOR_CATALOG_TOKEN"),
			},
			Warehouse: warehouse,
		},
		Mappings: []config.Mapping{
			{
				Topic:               "orders",
				Table:               "default.orders",
				Mode:                "append",
				CreateTableIfAbsent: true,
			},
		},
	}

	writer, err := New(cfg)
	if err != nil {
		t.Fatalf("New writer: %v", err)
	}

	records := []Record{
		{
			Topic:     "orders",
			Partition: 0,
			Offset:    1,
			Timestamp: time.Now().UnixMilli(),
			Key:       []byte("k1"),
			Value:     []byte(`{"id":1}`),
		},
	}
	if _, err := writer.Write(context.Background(), records); err != nil {
		t.Fatalf("Write: %v", err)
	}
}

func TestIcebergWriteWithLfsMetadata(t *testing.T) {
	catalogURI := os.Getenv("ICEBERG_PROCESSOR_CATALOG_URI")
	if catalogURI == "" {
		t.Skip("ICEBERG_PROCESSOR_CATALOG_URI not set")
	}
	catalogType := os.Getenv("ICEBERG_PROCESSOR_CATALOG_TYPE")
	if catalogType == "" {
		catalogType = "rest"
	}
	warehouse := os.Getenv("ICEBERG_PROCESSOR_WAREHOUSE")
	if warehouse == "" {
		t.Skip("ICEBERG_PROCESSOR_WAREHOUSE not set")
	}

	cfg := config.Config{
		Iceberg: config.IcebergConfig{
			Catalog: config.CatalogConfig{
				Type:  catalogType,
				URI:   catalogURI,
				Token: os.Getenv("ICEBERG_PROCESSOR_CATALOG_TOKEN"),
			},
			Warehouse: warehouse,
		},
		Mappings: []config.Mapping{
			{
				Topic:               "orders",
				Table:               "default.orders_lfs",
				Mode:                "append",
				CreateTableIfAbsent: true,
				Lfs: config.LfsConfig{
					Mode:          "resolve",
					StoreMetadata: true,
				},
			},
		},
	}

	writer, err := New(cfg)
	if err != nil {
		t.Fatalf("New writer: %v", err)
	}

	records := []Record{
		{
			Topic:     "orders",
			Partition: 0,
			Offset:    2,
			Timestamp: time.Now().UnixMilli(),
			Key:       []byte("k2"),
			Value:     []byte(`{"id":2}`),
			Columns: map[string]interface{}{
				"lfs_bucket":       "bucket",
				"lfs_key":          "key",
				"lfs_blob_size":    int64(5),
				"lfs_checksum":     "abc",
				"lfs_checksum_alg": "sha256",
				"lfs_content_type": "application/octet-stream",
			},
		},
	}
	if _, err := writer.Write(context.Background(), records); err != nil {
		t.Fatalf("Write: %v", err)
	}
}
