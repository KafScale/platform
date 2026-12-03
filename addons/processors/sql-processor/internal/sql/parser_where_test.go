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

package sql

import (
	"math"
	"strings"
	"testing"
)

func TestParseQuotedIdentifiers(t *testing.T) {
	q, err := Parse(`SELECT count(*) FROM "c-zstd" LAST 24h;`)
	if err != nil || q.Topic != "c-zstd" || q.Last != "24h" {
		t.Fatalf("unexpected query: %+v %v", q, err)
	}
	q, err = Parse(`SELECT * FROM "MyTopic" "T" LEFT JOIN "Other-Topic" "J" ON "T"._key = "J"._key WITHIN 1h LAST 1h`)
	if err != nil {
		t.Fatal(err)
	}
	if q.Topic != "MyTopic" || q.TopicAlias != "T" || q.JoinTopic != "Other-Topic" || q.JoinAlias != "J" || q.JoinType != "left" {
		t.Fatalf("unexpected query: %+v", q)
	}
	if q.JoinOn == nil || q.JoinOn.Left.Side != "left" || q.JoinOn.Right.Side != "right" {
		t.Fatalf("unexpected join condition: %+v", q.JoinOn)
	}
	q, err = Parse(`SELECT * FROM Orders JOIN "Payments" ON orders._key = payments._key WITHIN 1h LAST 1h`)
	if err != nil || q.Topic != "orders" || q.JoinTopic != "Payments" || q.JoinType != "inner" {
		t.Fatalf("unexpected query: %+v %v", q, err)
	}
	q, err = Parse(`DESCRIBE "c-zstd";`)
	if err != nil || q.Type != QueryDescribe || q.Topic != "c-zstd" {
		t.Fatalf("unexpected query: %+v %v", q, err)
	}
	q, err = Parse(`SHOW PARTITIONS FROM "c-zstd";`)
	if err != nil || q.Type != QueryShowPartitions || q.Topic != "c-zstd" {
		t.Fatalf("unexpected query: %+v %v", q, err)
	}
	q, err = Parse(`DESCRIBE Orders;`)
	if err != nil || q.Topic != "orders" {
		t.Fatalf("unexpected query: %+v %v", q, err)
	}
}

func TestParseWhereKey(t *testing.T) {
	q, err := Parse(`SELECT * FROM orders WHERE _key = 'Order ''7'' last 5' LIMIT 3;`)
	if err != nil {
		t.Fatal(err)
	}
	if q.Key == nil || *q.Key != `Order '7' last 5` {
		t.Fatalf("unexpected key: %v", q.Key)
	}
	if q.Last != "" || q.Limit != "3" {
		t.Fatalf("literal leaked into keywords: %+v", q)
	}
	q, err = Parse(`SELECT * FROM orders WHERE _key='a' AND _partition=1 ORDER BY _ts DESC`)
	if err != nil || q.Key == nil || *q.Key != "a" || q.Partition == nil || *q.Partition != 1 || q.OrderBy != "_ts" {
		t.Fatalf("unexpected query: %+v %v", q, err)
	}
}

func TestParseWhereTimestamp(t *testing.T) {
	cases := []struct {
		where string
		min   *int64
		max   *int64
	}{
		{`_ts >= 100`, i64(100), nil},
		{`_ts > 100`, i64(101), nil},
		{`_ts <= 100`, nil, i64(100)},
		{`_ts < 100`, nil, i64(99)},
		{`_ts = 100`, i64(100), i64(100)},
		{`_ts >= 100 AND _ts >= 50 AND _ts <= 200 AND _ts <= 300`, i64(100), i64(200)},
		{`_ts >= '1970-01-01 00:00:01'`, i64(1000), nil},
		{`_ts >= '1970-01-01 00:00:01.250'`, i64(1250), nil},
		{`_ts >= '1970-01-02'`, i64(86400000), nil},
		{`_ts >= '1970-01-01T00:00:02Z'`, i64(2000), nil},
		{`_ts BETWEEN '1970-01-01 00:00:01' AND '1970-01-01 00:00:03'`, i64(1000), i64(3000)},
		{`_ts between 5 and 9 and _offset >= 1`, i64(5), i64(9)},
	}
	for _, tc := range cases {
		q, err := Parse(`SELECT * FROM orders WHERE ` + tc.where + `;`)
		if err != nil {
			t.Fatalf("%s: %v", tc.where, err)
		}
		if !equalInt64Ptr(q.TsMin, tc.min) || !equalInt64Ptr(q.TsMax, tc.max) {
			t.Fatalf("%s: got %v %v", tc.where, deref(q.TsMin), deref(q.TsMax))
		}
	}
}

func TestParseWhereOffsetOperators(t *testing.T) {
	q, err := Parse(`SELECT * FROM orders WHERE _offset > 4 AND _offset < 9 LAST 1h`)
	if err != nil || !equalInt64Ptr(q.OffsetMin, i64(5)) || !equalInt64Ptr(q.OffsetMax, i64(8)) {
		t.Fatalf("unexpected query: %+v %v", q, err)
	}
	q, err = Parse(`SELECT * FROM orders WHERE _offset = 7`)
	if err != nil || !equalInt64Ptr(q.OffsetMin, i64(7)) || !equalInt64Ptr(q.OffsetMax, i64(7)) {
		t.Fatalf("unexpected query: %+v %v", q, err)
	}
}

func TestParseWhereErrors(t *testing.T) {
	cases := []struct {
		where string
		want  string
	}{
		{`_ts >= now() - interval '1 hour'`, "invalid timestamp"},
		{`_ts != 5`, "unsupported timestamp operator"},
		{`_ts >= 'yesterday'`, "invalid timestamp"},
		{`_ts between 1 and`, "unsupported where clause"},
		{`_ts between 1 or 2`, "unsupported where clause"},
		{`_ts between 'x' and 2`, "invalid timestamp"},
		{`_ts between 1 and 'x'`, "invalid timestamp"},
		{`_ts > 9223372036854775807`, "unsupported timestamp operator"},
		{`_ts < -9223372036854775808`, "unsupported timestamp operator"},
		{`_offset != 5`, "unsupported offset operator"},
		{`_offset >= x`, "invalid offset value"},
		{`_partition > 1`, "unsupported partition filter"},
		{`_partition = x`, "invalid partition value"},
		{`_key > 'a'`, "unsupported key filter"},
		{`_key = 5`, "unsupported key filter"},
		{`_key = 'unterminated`, "unterminated string literal"},
		{`_key`, "unsupported where clause"},
		{`_key = 'a' _offset = 1`, "unsupported where clause"},
		{`_key = 'a' OR _offset = 1`, "unsupported where clause"},
		{`_key = 'a' AND`, "unsupported where clause"},
		{`_value = 'a'`, "unsupported where clause"},
		{``, "unsupported where clause"},
	}
	for _, tc := range cases {
		_, err := Parse(`SELECT * FROM orders WHERE ` + tc.where)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%q: got %v, want %q", tc.where, err, tc.want)
		}
	}
}

func TestBoundRejectsOverflow(t *testing.T) {
	var min, max *int64
	if err := bound(">", math.MaxInt64, &min, &max); err == nil {
		t.Fatal("expected overflow error")
	}
	if err := bound("<", math.MinInt64, &min, &max); err == nil {
		t.Fatal("expected overflow error")
	}
	if err := bound("~", 1, &min, &max); err == nil {
		t.Fatal("expected operator error")
	}
}

func TestMaskLiterals(t *testing.T) {
	got := maskLiterals(`where _key = 'a last' and x = 'it''s'`)
	want := `where _key = '______' and x = '__''_'`
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestTokenizeWhereOperators(t *testing.T) {
	tokens, err := tokenizeWhere(" a>=1 b<>2\tc!=3 d=='x y' e=>f g<h ")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"a", ">=", "1", "b", "<>", "2", "c", "!=", "3", "d", "==", "'x y'", "e", "=>", "f", "g", "<", "h"}
	if strings.Join(tokens, "|") != strings.Join(want, "|") {
		t.Fatalf("got %q", tokens)
	}
}

func TestParseTimestampLiteralEmpty(t *testing.T) {
	if _, err := parseTimestampLiteral(" "); err == nil {
		t.Fatal("expected empty timestamp error")
	}
}

func i64(v int64) *int64 { return &v }

func deref(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

func equalInt64Ptr(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func TestParseMissingTopicIsAnError(t *testing.T) {
	for _, query := range []string{`SELECT * FROM`, `DESCRIBE`, `SHOW PARTITIONS`} {
		if _, err := Parse(query); err == nil {
			t.Fatalf("%q: expected an error", query)
		}
	}
}

func TestParseKeyLiteralDoesNotLeakIntoTokens(t *testing.T) {
	cases := []struct {
		query string
		key   string
	}{
		{`SELECT * FROM orders WHERE _key = 'a join b'`, "a join b"},
		{`SELECT * FROM orders WHERE _key = 'x scan full y'`, "x scan full y"},
		{`SELECT * FROM orders WHERE _key = 'a from b' LIMIT 2`, "a from b"},
		{`SELECT * FROM orders WHERE _key = 'left join c on d' AND _partition = 1`, "left join c on d"},
		{`SELECT * FROM orders WHERE _key = 'two  spaces   inside'`, "two  spaces   inside"},
	}
	for _, tc := range cases {
		q, err := Parse(tc.query)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		if q.Topic != "orders" || q.JoinTopic != "" || q.ScanFull || q.Key == nil || *q.Key != tc.key {
			t.Fatalf("%s: unexpected query %+v", tc.query, q)
		}
	}
}

func TestParseKeyLiteralWithNonASCIICharacters(t *testing.T) {
	for _, key := range []string{"\u0130stanbul", "\u212Aelvin", "\u023Aaa", "plain \u00e9\u00e8 text", "\u0130\u0130\u0130\u0130\u0130\u0130"} {
		q, err := Parse("SELECT * FROM orders WHERE _key = '" + key + "' AND _partition = 1 LIMIT 5")
		if err != nil {
			t.Fatalf("%q: %v", key, err)
		}
		if q.Key == nil || *q.Key != key || q.Partition == nil || *q.Partition != 1 || q.Limit != "5" {
			t.Fatalf("%q: unexpected query %+v", key, q)
		}
	}
	q, err := Parse("SELECT \u0130 FROM orders")
	if err != nil || q.Topic != "orders" {
		t.Fatalf("unexpected query %+v %v", q, err)
	}
}

func TestParseQualifiedColumnsKeepQuotedCase(t *testing.T) {
	q, err := Parse(`SELECT * FROM "MyTopic" JOIN "OtherTopic" ON "MyTopic"._key = "OtherTopic"._key WITHIN 1h LAST 1h`)
	if err != nil {
		t.Fatal(err)
	}
	if q.JoinOn == nil || q.JoinOn.Left.Side != "left" || q.JoinOn.Right.Side != "right" || q.JoinOn.Right.Source != "OtherTopic" {
		t.Fatalf("unexpected join condition: %+v", q.JoinOn)
	}
	q, err = Parse(`SELECT "MyTopic"._KEY FROM "MyTopic"`)
	if err != nil || q.Select[0].Source != "MyTopic" || q.Select[0].Column != "_key" {
		t.Fatalf("unexpected select %+v %v", q.Select, err)
	}
}

func TestSplitFieldsKeepsRawFieldsInStep(t *testing.T) {
	masked := maskLiterals(asciiLower("SELECT  *  FROM \"T\" WHERE _key = 'A B'\u00a0LIMIT 1"))
	raw := "SELECT  *  FROM \"T\" WHERE _key = 'A B'\u00a0LIMIT 1"
	fields, rawFields := splitFields(masked, raw)
	if len(fields) != len(rawFields) || len(fields) != 10 || rawFields[7] != "'A B'" || fields[7] != "'___'" || rawFields[3] != `"T"` {
		t.Fatalf("fields %q raw %q", fields, rawFields)
	}
	if f, r := splitFields("", ""); len(f) != 0 || len(r) != 0 {
		t.Fatal("expected no fields")
	}
}

func TestASCIILowerLeavesOtherRunesAlone(t *testing.T) {
	if got := asciiLower("AbC \u0130\u212A\u00c9"); got != "abc \u0130\u212A\u00c9" {
		t.Fatalf("got %q", got)
	}
}

func TestParseRejectsEmptyStatements(t *testing.T) {
	for _, query := range []string{"", "   ", ";", " ; "} {
		if _, err := Parse(query); err == nil {
			t.Fatalf("%q: expected an error", query)
		}
	}
	if source, column := parseColumnRef("  "); source != "" || column != "" {
		t.Fatalf("got %q %q", source, column)
	}
}

func TestASCIILowerKeepsInvalidBytes(t *testing.T) {
	in := "AB\xff\xfeC\xc3"
	got := asciiLower(in)
	if len(got) != len(in) || got != "ab\xff\xfec\xc3" {
		t.Fatalf("got %q", got)
	}
}

func TestParseWithInvalidUTF8DoesNotPanic(t *testing.T) {
	queries := []string{
		"SELECT * FROM orders WHERE _key = 'a\xffb' LIMIT 2",
		"SELECT * FROM orders\xff\xfe WHERE _partition = 1",
		"\xff\xfe\xfd SELECT",
		"SELECT \xff FROM \"t\xfe\" JOIN x\xff ON a = b",
	}
	for _, query := range queries {
		_, _ = Parse(query)
	}
	q, err := Parse("SELECT * FROM orders WHERE _key = 'a\xffb' LIMIT 2")
	if err != nil || q.Key == nil || *q.Key != "a\xffb" {
		t.Fatalf("unexpected query %+v %v", q, err)
	}
}
