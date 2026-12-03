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
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/config"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	iceberg "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func TestMissingRequired(t *testing.T) {
	cases := []struct {
		name    string
		columns []config.Column
		record  Record
		want    string
	}{
		{"no columns", nil, Record{Value: []byte("hello")}, ""},
		{"optional column missing", []config.Column{{Name: "status", Type: "string"}}, Record{Value: []byte("hello")}, ""},
		{"not json", []config.Column{{Name: "order_id", Type: "long", Required: true}}, Record{Value: []byte("hello")}, "order_id"},
		{"empty value", []config.Column{{Name: "order_id", Type: "long", Required: true}}, Record{}, "order_id"},
		{"field absent", []config.Column{{Name: "order_id", Type: "long", Required: true}}, Record{Value: []byte(`{"status":"paid"}`)}, "order_id"},
		{"field null", []config.Column{{Name: "order_id", Type: "long", Required: true}}, Record{Value: []byte(`{"order_id":null}`)}, "order_id"},
		{"field zero", []config.Column{{Name: "order_id", Type: "long", Required: true}}, Record{Value: []byte(`{"order_id":0}`)}, ""},
		{"wrong type", []config.Column{{Name: "order_id", Type: "long", Required: true}}, Record{Value: []byte(`{"order_id":"x"}`)}, "order_id"},
		{"second required missing", []config.Column{{Name: "a", Type: "long", Required: true}, {Name: "b", Type: "string", Required: true}}, Record{Value: []byte(`{"a":1}`)}, "b"},
		{"extras satisfy", []config.Column{{Name: "order_id", Type: "long", Required: true}}, Record{Value: []byte("hello"), Columns: map[string]interface{}{"order_id": int64(3)}}, ""},
		{"extras unusable", []config.Column{{Name: "order_id", Type: "long", Required: true}}, Record{Value: []byte(`{"order_id":1}`), Columns: map[string]interface{}{"order_id": nil}}, "order_id"},
	}
	for _, tc := range cases {
		if got := missingRequired(tc.columns, extractJSONValues(tc.record.Value), tc.record.Columns); got != tc.want {
			t.Fatalf("%s: got %q want %q", tc.name, got, tc.want)
		}
	}
}

func TestConvertible(t *testing.T) {
	cases := []struct {
		typ   string
		value interface{}
		want  bool
	}{
		{"boolean", true, true},
		{"BOOLEAN", "true", false},
		{"int", float64(1), true},
		{"int", "1", false},
		{"long", float64(1), true},
		{"float", float64(1.5), true},
		{"float", "1.5", false},
		{"double", float64(1.5), true},
		{"string", "x", true},
		{"string", float64(1), false},
		{"binary", "x", true},
		{"binary", float64(1), false},
		{"timestamp", float64(5), true},
		{"timestamp", "2026-01-01T00:00:00Z", true},
		{"timestamp", "yesterday", false},
		{"date", float64(5), true},
		{"date", "2026-01-01T00:00:00Z", true},
		{"date", "yesterday", false},
		{"unknown", "x", false},
	}
	for _, tc := range cases {
		if got := convertible(tc.typ, tc.value); got != tc.want {
			t.Fatalf("%s %v: got %v want %v", tc.typ, tc.value, got, tc.want)
		}
	}
}

func requiredOrderSchema(t *testing.T) *arrow.Schema {
	t.Helper()
	iceSchema := iceberg.NewSchema(1,
		append(baseFields(),
			iceberg.NestedField{ID: 9, Name: "order_id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)...)
	arrowSchema, err := tableSchemaToArrow(iceSchema)
	if err != nil {
		t.Fatal(err)
	}
	return arrowSchema
}

func TestRecordsToArrowSkipsRecordsMissingRequiredColumn(t *testing.T) {
	arrowSchema := requiredOrderSchema(t)
	columns := []config.Column{{Name: "order_id", Type: "long", Required: true}}
	good := Record{Topic: "orders", Offset: 1, Value: []byte(`{"order_id":7}`)}
	bad := Record{Topic: "orders", Partition: 2, Offset: 3, Value: []byte("hello")}
	worse := Record{Topic: "orders", Partition: 2, Offset: 4, Value: []byte(`{"other":1}`)}

	reader, skipped, err := recordsToArrow(arrowSchema, columns, []Record{good, bad, worse})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	if skipped.count != 2 || skipped.firstOffset != 3 || skipped.column != "order_id" {
		t.Fatalf("unexpected skip summary %+v", skipped)
	}
	if !reader.Next() {
		t.Fatal("expected a record batch")
	}
	batch := reader.RecordBatch()
	if batch.NumRows() != 1 || batch.Column(3).(*array.Int64).Value(0) != 1 {
		t.Fatalf("expected only the good record, got %d rows", batch.NumRows())
	}
	if batch.Column(8).(*array.Int64).Value(0) != 7 {
		t.Fatal("required column value lost")
	}
}

func TestRecordsToArrowSkipsEveryRecordWhenAllAreIncomplete(t *testing.T) {
	arrowSchema := requiredOrderSchema(t)
	columns := []config.Column{{Name: "order_id", Type: "long", Required: true}}
	reader, skipped, err := recordsToArrow(arrowSchema, columns, []Record{{Topic: "orders", Value: []byte("a")}, {Topic: "orders", Value: []byte("b")}})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	if skipped.count != 2 {
		t.Fatalf("expected two skips, got %+v", skipped)
	}
}

func newRegistryWriter(t *testing.T, cat *fakeCatalog, schemaJSON string) *icebergWriter {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(schemaJSON))
	}))
	t.Cleanup(server.Close)
	return &icebergWriter{
		catalog:   cat,
		warehouse: "s3://bucket",
		registry:  config.SchemaConfig{Registry: config.RegistryConfig{BaseURL: server.URL}},
		mappings: map[string]tableMapping{
			"orders": {
				identifier: table.Identifier{"demo", "orders"},
				autoCreate: true,
				mode:       "append",
				schema:     config.MappingSchemaConfig{Source: "registry"},
			},
		},
		schemas: make(map[string]*topicSchema),
		tables:  make(map[string]*table.Table),
	}
}

const requiredRegistrySchema = `{"type":"object","properties":{"order_id":{"type":"integer"}},"required":["order_id"]}`

func TestWriteSkipsRecordsMissingRegistryRequiredColumn(t *testing.T) {
	cat := &fakeCatalog{}
	writer := newRegistryWriter(t, cat, requiredRegistrySchema)
	records := []Record{
		{Topic: "orders", Offset: 0, Value: []byte("hello")},
		{Topic: "orders", Offset: 1, Value: []byte(`{"status":"paid"}`)},
	}
	skipped, err := writer.Write(context.Background(), records)
	if err != nil {
		t.Fatalf("write failed: %v", err)
	}
	if skipped != 2 {
		t.Fatalf("expected two skipped records, got %d", skipped)
	}
	if cat.commitCalls != 0 {
		t.Fatalf("expected no commit, got %d", cat.commitCalls)
	}
}

func TestWriteReturnsCatalogErrors(t *testing.T) {
	cat := &fakeCatalog{loadErr: errors.New("catalog down")}
	writer := newRegistryWriter(t, cat, requiredRegistrySchema)
	if _, err := writer.Write(context.Background(), []Record{{Topic: "orders", Value: []byte("x")}}); err == nil {
		t.Fatal("expected the catalog error")
	}
}

func TestWriteWithNoRecordsSkipsNothing(t *testing.T) {
	writer := newRegistryWriter(t, &fakeCatalog{}, requiredRegistrySchema)
	skipped, err := writer.Write(context.Background(), nil)
	if err != nil || skipped != 0 {
		t.Fatalf("got %d, %v", skipped, err)
	}
}

func TestRecordsToArrowWritesNullForMissingOptionalColumn(t *testing.T) {
	iceSchema := iceberg.NewSchema(1,
		append(baseFields(),
			iceberg.NestedField{ID: 9, Name: "status", Type: iceberg.PrimitiveTypes.String},
		)...)
	arrowSchema, err := tableSchemaToArrow(iceSchema)
	if err != nil {
		t.Fatal(err)
	}
	columns := []config.Column{{Name: "status", Type: "string"}}
	reader, _, err := recordsToArrow(arrowSchema, columns, []Record{{Topic: "orders", Value: []byte("hello")}})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	if !reader.Next() {
		t.Fatal("expected a record batch")
	}
	if !reader.RecordBatch().Column(8).IsNull(0) {
		t.Fatal("missing optional column was not null")
	}
}
