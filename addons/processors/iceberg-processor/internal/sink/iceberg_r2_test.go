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

package sink

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/config"
	iceberg "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	restcatalog "github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

var errR2Conflict = errors.New("CatalogCommitConflicts: Branch or tag main's snapshot has changed")

func r2Mapping(ident table.Identifier) tableMapping {
	return tableMapping{
		identifier: ident,
		autoCreate: true,
		mode:       "append",
		schema: config.MappingSchemaConfig{
			Source:  "mapping",
			Columns: []config.Column{{Name: "status", Type: "string"}},
		},
	}
}

func TestCreateTableLeavesLocationToManagingCatalog(t *testing.T) {
	ident := table.Identifier{"kafscale", "orders"}
	cat := &fakeCatalog{}
	writer := &icebergWriter{catalog: cat, warehouse: "acct_kafscale-r2-test", managesLocations: true}
	if _, err := writer.createTable(context.Background(), ident, r2Mapping(ident).schema, config.LfsConfig{}, "orders"); err != nil {
		t.Fatal(err)
	}
	if cat.created.Location != "" {
		t.Fatalf("location = %q", cat.created.Location)
	}
	for _, key := range []string{table.WriteDataPathKey, table.WriteMetadataPathKey} {
		if _, ok := cat.created.Properties[key]; ok {
			t.Fatalf("property %s set: %v", key, cat.created.Properties)
		}
	}
}

func TestCreateTableSetsLocationByDefault(t *testing.T) {
	ident := table.Identifier{"kafscale", "orders"}
	cat := &fakeCatalog{}
	writer := &icebergWriter{catalog: cat, warehouse: "s3://bucket/iceberg"}
	if _, err := writer.createTable(context.Background(), ident, r2Mapping(ident).schema, config.LfsConfig{}, "orders"); err != nil {
		t.Fatal(err)
	}
	if cat.created.Location != "s3://bucket/iceberg/kafscale/orders" {
		t.Fatalf("location = %q", cat.created.Location)
	}
	if cat.created.Properties[table.WriteDataPathKey] != "s3://bucket/iceberg/kafscale/orders/data" {
		t.Fatalf("properties = %v", cat.created.Properties)
	}
}

func TestEnsureTablePathsSkippedWhenCatalogManagesLocations(t *testing.T) {
	ident := table.Identifier{"kafscale", "orders"}
	meta, err := table.NewMetadata(defaultSchema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://bucket/__r2_data_catalog/a/b", iceberg.Properties{})
	if err != nil {
		t.Fatal(err)
	}
	cat := &fakeCatalog{meta: meta}
	writer := &icebergWriter{catalog: cat, warehouse: "acct_bucket", managesLocations: true}
	updated, err := writer.ensureTablePaths(context.Background(), table.New(ident, meta, "", cat.fsF, cat), ident)
	if err != nil || updated != nil {
		t.Fatalf("updated=%v err=%v", updated, err)
	}
	if cat.commitCalls != 0 {
		t.Fatalf("commit calls = %d", cat.commitCalls)
	}
}

func TestIsCommitConflictRecognizesR2(t *testing.T) {
	if !isCommitConflict(errR2Conflict) {
		t.Fatal("R2 commit conflict not retryable")
	}
	if isCommitConflict(errors.New("InvalidTableLocation: Invalid location")) {
		t.Fatal("location error treated as conflict")
	}
}

func r2Records(offset int64) []Record {
	return []Record{{Topic: "orders", Partition: 0, Offset: offset, Timestamp: 1, Value: []byte(`{"status":"new"}`)}}
}

func TestWriteReloadsTableAfterR2CommitConflict(t *testing.T) {
	ident := table.Identifier{"kafscale", "orders"}
	cat := &fakeCatalog{fs: io.LocalFS{}, conflictErr: errR2Conflict}
	newWriter := func() *icebergWriter {
		return &icebergWriter{
			catalog:   cat,
			warehouse: "file://" + t.TempDir(),
			mappings:  map[string]tableMapping{"orders": r2Mapping(ident)},
			schemas:   map[string]*topicSchema{},
			tables:    map[string]*table.Table{},
		}
	}
	first, second := newWriter(), newWriter()
	second.warehouse = first.warehouse
	ctx := context.Background()
	if _, _, err := first.loadTable(ctx, "orders"); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Write(ctx, r2Records(0)); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Write(ctx, r2Records(1)); err != nil {
		t.Fatalf("write after concurrent commit: %v", err)
	}
	if got := len(cat.meta.Snapshots()); got != 2 {
		t.Fatalf("snapshots = %d", got)
	}
}

func TestWriteDropsCachedTableAfterFailedCommit(t *testing.T) {
	ident := table.Identifier{"kafscale", "orders"}
	cat := &fakeCatalog{fs: io.LocalFS{}}
	writer := &icebergWriter{
		catalog:   &failingCommitCatalog{fakeCatalog: cat},
		warehouse: "file://" + t.TempDir(),
		mappings:  map[string]tableMapping{"orders": r2Mapping(ident)},
		schemas:   map[string]*topicSchema{},
		tables:    map[string]*table.Table{},
	}
	if _, err := writer.Write(context.Background(), r2Records(0)); err == nil {
		t.Fatal("expected write error")
	}
	if _, ok := writer.tables["orders"]; ok {
		t.Fatal("stale table kept in cache after failed commit")
	}
}

type failingCommitCatalog struct {
	*fakeCatalog
	onCommit func()
}

func (f *failingCommitCatalog) CommitTable(ctx context.Context, identifier table.Identifier, requirements []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	for _, u := range updates {
		if u.Action() == "add-snapshot" {
			if f.onCommit != nil {
				f.onCommit()
			}
			return nil, "", errors.New("ServiceFailure: storage unavailable")
		}
	}
	return f.fakeCatalog.CommitTable(ctx, identifier, requirements, updates)
}

func (f *failingCommitCatalog) CreateTable(ctx context.Context, identifier table.Identifier, schema *iceberg.Schema, opts ...catalog.CreateTableOpt) (*table.Table, error) {
	tbl, err := f.fakeCatalog.CreateTable(ctx, identifier, schema, opts...)
	if err != nil {
		return nil, err
	}
	return table.New(identifier, tbl.Metadata(), "", f.fsF, f), nil
}

func (f *failingCommitCatalog) LoadTable(ctx context.Context, identifier table.Identifier) (*table.Table, error) {
	if f.meta == nil {
		return nil, catalog.ErrNoSuchTable
	}
	return table.New(identifier, f.meta, "", f.fsF, f), nil
}

func TestCreateTableLogsCatalogError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/v1/config":
			_, _ = w.Write([]byte(`{"defaults":{},"overrides":{}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/namespaces":
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":{"message":"exists","type":"AlreadyExistsException","code":409}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/namespaces/kafscale/tables":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"Invalid location","type":"InvalidTableLocation","code":400}}`))
		default:
			cancel()
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"message":"Table not found","type":"NoSuchTableException","code":404}}`))
		}
	}))
	defer srv.Close()
	cat, err := restcatalog.NewCatalog(context.Background(), "rest", srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	ident := table.Identifier{"kafscale", "orders"}
	writer := &icebergWriter{catalog: cat, warehouse: "acct_bucket"}
	_, err = writer.createTableWithRetry(ctx, r2Mapping(ident), "orders")
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(buf.String(), "InvalidTableLocation: Invalid location") {
		t.Fatalf("log does not name the catalog error:\n%s", buf.String())
	}
}

func TestWriteCachesAppendedTableWhenReloadFails(t *testing.T) {
	ident := table.Identifier{"kafscale", "orders"}
	cat := &fakeCatalog{fs: io.LocalFS{}}
	writer := &icebergWriter{
		catalog:   cat,
		warehouse: "file://" + t.TempDir(),
		mappings:  map[string]tableMapping{"orders": r2Mapping(ident)},
		schemas:   map[string]*topicSchema{},
		tables:    map[string]*table.Table{},
	}
	ctx := context.Background()
	if _, _, err := writer.loadTable(ctx, "orders"); err != nil {
		t.Fatal(err)
	}
	cat.loadErr = errors.New("ServiceUnavailable: catalog busy")
	if _, err := writer.Write(ctx, r2Records(0)); err != nil {
		t.Fatal(err)
	}
	cached := writer.tables["orders"]
	if cached == nil || cached.CurrentSnapshot() == nil {
		t.Fatal("cache kept the table from before the append")
	}
}

func TestCommitHTTPConflictIsRetryableWithoutBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/config" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"defaults":{},"overrides":{}}`))
			return
		}
		w.WriteHeader(http.StatusConflict)
	}))
	defer srv.Close()
	cat, err := restcatalog.NewCatalog(context.Background(), "rest", srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = cat.CommitTable(context.Background(), table.Identifier{"kafscale", "orders"}, nil, nil)
	if err == nil || !isCommitConflict(err) {
		t.Fatalf("409 without body not treated as conflict: %v", err)
	}
}

func TestWriteDropsCachedTableWhenCancelledDuringRetry(t *testing.T) {
	ident := table.Identifier{"kafscale", "orders"}
	cat := &failingCommitCatalog{fakeCatalog: &fakeCatalog{fs: io.LocalFS{}}}
	writer := &icebergWriter{
		catalog:   cat,
		warehouse: "file://" + t.TempDir(),
		mappings:  map[string]tableMapping{"orders": r2Mapping(ident)},
		schemas:   map[string]*topicSchema{},
		tables:    map[string]*table.Table{},
	}
	if _, _, err := writer.loadTable(context.Background(), "orders"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cat.onCommit = cancel
	if _, err := writer.Write(ctx, r2Records(0)); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if _, ok := writer.tables["orders"]; ok {
		t.Fatal("table kept in cache after a cancelled write")
	}
}
