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
	"strings"
	"testing"

	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/config"
	iceberg "github.com/apache/iceberg-go"
)

func TestMissingRequiredColumn(t *testing.T) {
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
		if got := MissingRequiredColumn(tc.columns, tc.record); got != tc.want {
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

func TestRecordsToArrowRejectsMissingRequiredColumn(t *testing.T) {
	iceSchema := iceberg.NewSchema(1,
		append(baseFields(),
			iceberg.NestedField{ID: 9, Name: "order_id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)...)
	arrowSchema, err := tableSchemaToArrow(iceSchema)
	if err != nil {
		t.Fatal(err)
	}
	columns := []config.Column{{Name: "order_id", Type: "long", Required: true}}
	good := Record{Topic: "orders", Offset: 1, Value: []byte(`{"order_id":7}`)}
	bad := Record{Topic: "orders", Partition: 2, Offset: 3, Value: []byte("hello")}

	reader, err := recordsToArrow(arrowSchema, columns, []Record{good})
	if err != nil {
		t.Fatal(err)
	}
	reader.Release()

	_, err = recordsToArrow(arrowSchema, columns, []Record{good, bad})
	if err == nil || !strings.Contains(err.Error(), `orders:2:3 has no value for required column "order_id"`) {
		t.Fatalf("got %v", err)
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
	reader, err := recordsToArrow(arrowSchema, columns, []Record{{Topic: "orders", Value: []byte("hello")}})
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
