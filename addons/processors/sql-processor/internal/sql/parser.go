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
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

func Parse(query string) (Query, error) {
	trimmed := strings.TrimSpace(query)
	if trimmed == "" {
		return Query{}, fmt.Errorf("empty query")
	}

	trimmed = strings.TrimSuffix(trimmed, ";")
	masked := maskLiterals(asciiLower(trimmed))
	fields, rawFields := splitFields(masked, trimmed)
	if len(fields) == 0 {
		return Query{}, fmt.Errorf("empty query")
	}

	switch fields[0] {
	case "show":
		return parseShow(fields, rawFields)
	case "describe":
		return parseDescribe(fields, rawFields)
	case "select":
		return parseSelect(trimmed, masked, fields, rawFields)
	case "explain":
		return parseExplain(trimmed)
	default:
		return Query{Type: QueryUnknown}, fmt.Errorf("unsupported statement")
	}
}

func asciiLower(s string) string {
	out := []byte(s)
	for i, c := range out {
		if c >= 'A' && c <= 'Z' {
			out[i] = c + 'a' - 'A'
		}
	}
	return string(out)
}

func splitFields(masked string, raw string) ([]string, []string) {
	var fields, rawFields []string
	start := -1
	for i, r := range masked {
		if unicode.IsSpace(r) {
			if start >= 0 {
				fields = append(fields, masked[start:i])
				rawFields = append(rawFields, raw[start:i])
				start = -1
			}
		} else if start < 0 {
			start = i
		}
	}
	if start >= 0 {
		fields = append(fields, masked[start:])
		rawFields = append(rawFields, raw[start:])
	}
	return fields, rawFields
}

func identifier(raw string) string {
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		return raw[1 : len(raw)-1]
	}
	return asciiLower(raw)
}

func maskLiterals(lower string) string {
	masked := []byte(lower)
	inside := false
	for i, c := range masked {
		if c == '\'' {
			inside = !inside
			continue
		}
		if inside {
			masked[i] = '_'
		}
	}
	return string(masked)
}

func parseShow(fields []string, rawFields []string) (Query, error) {
	if len(fields) >= 2 && fields[1] == "topics" {
		return Query{Type: QueryShowTopics}, nil
	}
	if len(fields) >= 4 && fields[1] == "partitions" && fields[2] == "from" {
		return Query{Type: QueryShowPartitions, Topic: identifier(rawFields[3])}, nil
	}
	return Query{Type: QueryUnknown}, fmt.Errorf("unsupported show statement")
}

func parseDescribe(fields []string, rawFields []string) (Query, error) {
	if len(fields) < 2 {
		return Query{Type: QueryUnknown}, fmt.Errorf("describe requires topic")
	}
	return Query{Type: QueryDescribe, Topic: identifier(rawFields[1])}, nil
}

func parseExplain(raw string) (Query, error) {
	trimmed := strings.TrimSpace(raw)
	lower := asciiLower(trimmed)
	if !strings.HasPrefix(lower, "explain") {
		return Query{Type: QueryUnknown}, fmt.Errorf("invalid explain")
	}
	inner := strings.TrimSpace(trimmed[len("explain"):])
	if inner == "" {
		return Query{Type: QueryUnknown}, fmt.Errorf("explain requires query")
	}
	parsed, err := Parse(inner)
	if err != nil {
		return Query{Type: QueryUnknown}, err
	}
	if parsed.Type != QuerySelect {
		return Query{Type: QueryUnknown}, fmt.Errorf("explain supports select only")
	}
	return Query{Type: QueryExplain, Explain: &parsed}, nil
}

func parseSelect(raw string, lower string, fields []string, rawFields []string) (Query, error) {
	selectCols, err := parseSelectColumns(raw, lower)
	if err != nil {
		return Query{Type: QueryUnknown}, err
	}

	topic, topicAlias, err := parseFromClause(fields, rawFields)
	if err != nil {
		return Query{Type: QueryUnknown}, err
	}

	joinType, joinTopic, joinAlias := parseJoin(fields, rawFields)
	var joinOn *JoinCondition
	if joinType != "" && joinTopic == "" {
		return Query{Type: QueryUnknown}, fmt.Errorf("join requires topic")
	}
	if joinTopic != "" {
		cond, condErr := parseJoinCondition(raw, lower, topic, topicAlias, joinTopic, joinAlias)
		if condErr != nil {
			return Query{Type: QueryUnknown}, condErr
		}
		joinOn = cond
	}

	where, err := parseWhere(raw, lower)
	if err != nil {
		return Query{Type: QueryUnknown}, err
	}

	return Query{
		Type:       QuerySelect,
		Topic:      topic,
		TopicAlias: topicAlias,
		JoinTopic:  joinTopic,
		JoinAlias:  joinAlias,
		JoinType:   joinType,
		JoinOn:     joinOn,
		Select:     selectCols,
		GroupBy:    parseGroupBy(raw, lower),
		OrderBy:    parseOrderBy(raw, lower),
		OrderDesc:  parseOrderDesc(raw, lower),
		Limit:      parseLimitToken(lower),
		Partition:  where.partition,
		OffsetMin:  where.offsetMin,
		OffsetMax:  where.offsetMax,
		Key:        where.key,
		TsMin:      where.tsMin,
		TsMax:      where.tsMax,
		TimeWindow: parseKeywordValue(lower, "within"),
		Last:       parseKeywordValue(lower, "last"),
		Tail:       parseKeywordValue(lower, "tail"),
		ScanFull:   hasToken(fields, "scan") && hasToken(fields, "full"),
	}, nil
}

func parseJoin(fields []string, rawFields []string) (string, string, string) {
	for i, field := range fields {
		if field == "join" && i+1 < len(fields) {
			joinAlias := ""
			if i+2 < len(fields) && !isKeyword(fields[i+2]) {
				joinAlias = identifier(rawFields[i+2])
			}
			return "inner", identifier(rawFields[i+1]), joinAlias
		}
		if field == "left" && i+2 < len(fields) && fields[i+1] == "join" {
			joinAlias := ""
			if i+3 < len(fields) && !isKeyword(fields[i+3]) {
				joinAlias = identifier(rawFields[i+3])
			}
			return "left", identifier(rawFields[i+2]), joinAlias
		}
	}
	return "", "", ""
}

func parseFromClause(fields []string, rawFields []string) (string, string, error) {
	for i, field := range fields {
		if field != "from" || i+1 >= len(fields) {
			continue
		}
		alias := ""
		if i+2 < len(fields) && !isKeyword(fields[i+2]) {
			alias = identifier(rawFields[i+2])
		}
		return identifier(rawFields[i+1]), alias, nil
	}
	return "", "", fmt.Errorf("select requires from <topic>")
}

func parseSelectColumns(raw string, lower string) ([]SelectColumn, error) {
	selectIdx := keywordIndex(lower, "select")
	fromIdx := keywordIndex(lower, "from")
	if selectIdx == -1 || fromIdx == -1 || fromIdx <= selectIdx {
		return nil, fmt.Errorf("select requires from <topic>")
	}

	rawCols := strings.TrimSpace(raw[selectIdx+len("select") : fromIdx])
	if rawCols == "" {
		return []SelectColumn{{Kind: SelectColumnStar, Raw: "*"}}, nil
	}
	parts := splitColumns(rawCols)
	cols := make([]SelectColumn, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		col, err := parseSelectColumn(part)
		if err != nil {
			return nil, err
		}
		cols = append(cols, col)
	}
	if len(cols) == 0 {
		return []SelectColumn{{Kind: SelectColumnStar, Raw: "*"}}, nil
	}
	return cols, nil
}

var errUnsupportedWhere = fmt.Errorf("unsupported where clause")

type whereFilters struct {
	partition *int32
	offsetMin *int64
	offsetMax *int64
	key       *string
	tsMin     *int64
	tsMax     *int64
}

func parseWhere(raw string, lower string) (whereFilters, error) {
	var filters whereFilters
	idx := keywordIndex(lower, "where")
	if idx == -1 {
		return filters, nil
	}
	start := idx + len("where")
	end := start + clauseEnd(lower[start:], []string{"limit", "last", "tail", "within", "scan", "group by", "order by"})
	tokens, err := tokenizeWhere(raw[start:end])
	if err != nil {
		return filters, err
	}
	if len(tokens) == 0 {
		return filters, errUnsupportedWhere
	}
	for i := 0; i < len(tokens); {
		if i > 0 {
			if asciiLower(tokens[i]) != "and" {
				return filters, errUnsupportedWhere
			}
			i++
		}
		used, err := filters.apply(tokens[i:])
		if err != nil {
			return filters, err
		}
		i += used
	}
	return filters, nil
}

func (f *whereFilters) apply(tokens []string) (int, error) {
	if len(tokens) < 3 {
		return 0, errUnsupportedWhere
	}
	op := asciiLower(tokens[1])
	switch asciiLower(tokens[0]) {
	case "_partition":
		if op != "=" {
			return 0, fmt.Errorf("unsupported partition filter")
		}
		value, err := parseInt32(tokens[2])
		if err != nil {
			return 0, fmt.Errorf("invalid partition value")
		}
		f.partition = &value
		return 3, nil
	case "_offset":
		value, err := parseInt64(tokens[2])
		if err != nil {
			return 0, fmt.Errorf("invalid offset value")
		}
		if err := bound(op, value, &f.offsetMin, &f.offsetMax); err != nil {
			return 0, fmt.Errorf("unsupported offset operator")
		}
		return 3, nil
	case "_key":
		if op != "=" || !isLiteral(tokens[2]) {
			return 0, fmt.Errorf("unsupported key filter")
		}
		key := unquoteLiteral(tokens[2])
		f.key = &key
		return 3, nil
	case "_ts":
		return f.applyTimestamp(op, tokens)
	default:
		return 0, errUnsupportedWhere
	}
}

func (f *whereFilters) applyTimestamp(op string, tokens []string) (int, error) {
	if op == "between" {
		if len(tokens) < 5 || asciiLower(tokens[3]) != "and" {
			return 0, errUnsupportedWhere
		}
		low, err := timestampValue(tokens[2])
		if err != nil {
			return 0, err
		}
		high, err := timestampValue(tokens[4])
		if err != nil {
			return 0, err
		}
		raiseMin(&f.tsMin, low)
		lowerMax(&f.tsMax, high)
		return 5, nil
	}
	value, err := timestampValue(tokens[2])
	if err != nil {
		return 0, err
	}
	if err := bound(op, value, &f.tsMin, &f.tsMax); err != nil {
		return 0, fmt.Errorf("unsupported timestamp operator")
	}
	return 3, nil
}

func bound(op string, value int64, min **int64, max **int64) error {
	switch op {
	case ">=":
		raiseMin(min, value)
	case ">":
		if value == math.MaxInt64 {
			return fmt.Errorf("value out of range")
		}
		raiseMin(min, value+1)
	case "<=":
		lowerMax(max, value)
	case "<":
		if value == math.MinInt64 {
			return fmt.Errorf("value out of range")
		}
		lowerMax(max, value-1)
	case "=":
		raiseMin(min, value)
		lowerMax(max, value)
	default:
		return fmt.Errorf("unsupported operator %q", op)
	}
	return nil
}

func raiseMin(min **int64, value int64) {
	if *min == nil || value > **min {
		*min = &value
	}
}

func lowerMax(max **int64, value int64) {
	if *max == nil || value < **max {
		*max = &value
	}
}

func timestampValue(token string) (int64, error) {
	if isLiteral(token) {
		return parseTimestampLiteral(unquoteLiteral(token))
	}
	return parseTimestampLiteral(token)
}

func isLiteral(token string) bool {
	return len(token) >= 2 && token[0] == '\'' && token[len(token)-1] == '\''
}

func unquoteLiteral(token string) string {
	return strings.ReplaceAll(token[1:len(token)-1], "''", "'")
}

func tokenizeWhere(clause string) ([]string, error) {
	var tokens []string
	for i := 0; i < len(clause); {
		c := clause[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '\'':
			end := literalEnd(clause, i)
			if end < 0 {
				return nil, fmt.Errorf("unterminated string literal")
			}
			tokens = append(tokens, clause[i:end])
			i = end
		case strings.IndexByte("<>=!", c) >= 0:
			end := i + 1
			if end < len(clause) && strings.IndexByte("=>", clause[end]) >= 0 {
				end++
			}
			tokens = append(tokens, clause[i:end])
			i = end
		default:
			end := i + 1
			for end < len(clause) && strings.IndexByte(" \t\n\r'<>=!", clause[end]) < 0 {
				end++
			}
			tokens = append(tokens, clause[i:end])
			i = end
		}
	}
	return tokens, nil
}

func literalEnd(clause string, start int) int {
	for i := start + 1; i < len(clause); i++ {
		if clause[i] != '\'' {
			continue
		}
		if i+1 < len(clause) && clause[i+1] == '\'' {
			i++
			continue
		}
		return i + 1
	}
	return -1
}
func parseInt32(raw string) (int32, error) {
	value, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return 0, err
	}
	return int32(value), nil
}

func parseInt64(raw string) (int64, error) {
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, err
	}
	return value, nil
}

func hasToken(fields []string, token string) bool {
	for _, field := range fields {
		if field == token {
			return true
		}
	}
	return false
}

func isKeyword(value string) bool {
	switch value {
	case "join", "left", "where", "group", "order", "limit", "last", "tail", "within", "scan":
		return true
	default:
		return false
	}
}

func parseKeywordValue(lower string, keyword string) string {
	re := regexp.MustCompile(`(?i)\b` + regexp.QuoteMeta(keyword) + `\s+(\S+)`)
	match := re.FindStringSubmatch(lower)
	if len(match) < 2 {
		return ""
	}
	return strings.TrimSpace(match[1])
}

func parseLimitToken(lower string) string {
	re := regexp.MustCompile(`(?i)\blimit\s+(\d+)`)
	match := re.FindStringSubmatch(lower)
	if len(match) < 2 {
		return ""
	}
	return match[1]
}

func parseGroupBy(raw string, lower string) []string {
	groupIdx := keywordIndex(lower, "group by")
	if groupIdx == -1 {
		return nil
	}
	rest := raw[groupIdx+len("group by"):]
	restLower := lower[groupIdx+len("group by"):]
	end := clauseEnd(restLower, []string{"order by", "limit", "last", "tail", "within", "scan"})
	list := strings.TrimSpace(rest[:end])
	return splitIdentifiers(list)
}

func parseOrderBy(raw string, lower string) string {
	orderIdx := keywordIndex(lower, "order by")
	if orderIdx == -1 {
		return ""
	}
	rest := raw[orderIdx+len("order by"):]
	restLower := lower[orderIdx+len("order by"):]
	end := clauseEnd(restLower, []string{"limit", "last", "tail", "within", "scan", "group by"})
	list := strings.TrimSpace(rest[:end])
	fields := strings.Fields(asciiLower(list))
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

func parseOrderDesc(raw string, lower string) bool {
	orderIdx := keywordIndex(lower, "order by")
	if orderIdx == -1 {
		return false
	}
	rest := raw[orderIdx+len("order by"):]
	restLower := asciiLower(rest)
	end := clauseEnd(restLower, []string{"limit", "last", "tail", "within", "scan", "group by"})
	fields := strings.Fields(restLower[:end])
	if len(fields) < 2 {
		return false
	}
	return fields[1] == "desc"
}

func parseTimestampLiteral(value string) (int64, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, fmt.Errorf("empty timestamp")
	}
	if numeric, err := strconv.ParseInt(value, 10, 64); err == nil {
		return numeric, nil
	}
	layouts := []string{
		"2006-01-02 15:04:05.000",
		"2006-01-02 15:04:05",
		"2006-01-02",
		time.RFC3339,
	}
	for _, layout := range layouts {
		if ts, err := time.Parse(layout, value); err == nil {
			return ts.UnixMilli(), nil
		}
	}
	return 0, fmt.Errorf("invalid timestamp %q", value)
}

func splitColumns(raw string) []string {
	parts := []string{}
	start := 0
	depth := 0
	for i, r := range raw {
		switch r {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				parts = append(parts, raw[start:i])
				start = i + 1
			}
		}
	}
	if start < len(raw) {
		parts = append(parts, raw[start:])
	}
	return parts
}

func parseSelectColumn(raw string) (SelectColumn, error) {
	expr, alias := splitAlias(raw)
	exprTrimmed := strings.TrimSpace(expr)
	out := SelectColumn{Raw: raw, Alias: alias}

	if exprTrimmed == "*" {
		out.Kind = SelectColumnStar
		return out, nil
	}

	if agg := parseAggregate(expr); agg != nil {
		out.Kind = SelectColumnAggregate
		out.AggFunc = agg.Func
		out.AggStar = agg.Star
		out.AggColumn = agg.Column
		out.AggJSONPath = agg.JSONPath
		out.AggSource = agg.Source
		if out.Alias == "" {
			out.Alias = agg.Name
		}
		return out, nil
	}

	if jsonValue := parseJSONValue(expr); jsonValue != nil {
		out.Kind = SelectColumnJSONValue
		out.JSONPath = jsonValue.Path
		out.Source = jsonValue.Source
		if out.Alias == "" {
			out.Alias = "json_value"
		}
		return out, nil
	}
	if jsonQuery := parseJSONQuery(expr); jsonQuery != nil {
		out.Kind = SelectColumnJSONQuery
		out.JSONPath = jsonQuery.Path
		out.Source = jsonQuery.Source
		if out.Alias == "" {
			out.Alias = "json_query"
		}
		return out, nil
	}
	if jsonExists := parseJSONExists(expr); jsonExists != nil {
		out.Kind = SelectColumnJSONExists
		out.JSONPath = jsonExists.Path
		out.Source = jsonExists.Source
		if out.Alias == "" {
			out.Alias = "json_exists"
		}
		return out, nil
	}

	source, column := parseColumnRef(exprTrimmed)
	out.Kind = SelectColumnField
	out.Source = source
	out.Column = column
	if out.Alias == "" {
		out.Alias = column
	}
	return out, nil
}

type aggregateSpec struct {
	Func     string
	Star     bool
	Column   string
	JSONPath string
	Source   string
	Name     string
}

func parseAggregate(expr string) *aggregateSpec {
	re := regexp.MustCompile(`(?i)^(count|min|max|sum|avg)\s*\((.*)\)$`)
	match := re.FindStringSubmatch(strings.TrimSpace(expr))
	if len(match) != 3 {
		return nil
	}
	fn := asciiLower(match[1])
	arg := strings.TrimSpace(match[2])
	spec := &aggregateSpec{Func: fn, Name: fn}
	if arg == "*" {
		spec.Star = true
		spec.Name = fn
		return spec
	}
	if jsonValue := parseJSONValue(arg); jsonValue != nil {
		spec.JSONPath = jsonValue.Path
		spec.Source = jsonValue.Source
		spec.Name = fn + "_json"
		return spec
	}
	source, column := parseColumnRef(arg)
	spec.Column = column
	spec.Source = source
	spec.Name = fn + "_" + column
	return spec
}

type jsonValueSpec struct {
	Source string
	Path   string
}

func parseJSONValue(expr string) *jsonValueSpec {
	return parseJSONFunc(expr, "json_value")
}

func parseJSONQuery(expr string) *jsonValueSpec {
	return parseJSONFunc(expr, "json_query")
}

func parseJSONExists(expr string) *jsonValueSpec {
	return parseJSONFunc(expr, "json_exists")
}

func parseJSONFunc(expr string, name string) *jsonValueSpec {
	re := regexp.MustCompile(`(?i)^` + regexp.QuoteMeta(name) + `\s*\(\s*([a-zA-Z0-9_\.]+)\s*,\s*'([^']+)'\s*\)$`)
	match := re.FindStringSubmatch(strings.TrimSpace(expr))
	if len(match) != 3 {
		return nil
	}
	source, column := parseColumnRef(match[1])
	if column != "_value" {
		return nil
	}
	return &jsonValueSpec{Source: source, Path: match[2]}
}

func parseColumnRef(expr string) (string, string) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return "", ""
	}
	parts := strings.Split(expr, ".")
	if len(parts) == 2 {
		return identifier(strings.TrimSpace(parts[0])), asciiLower(strings.TrimSpace(parts[1]))
	}
	return "", asciiLower(expr)
}

func splitAlias(raw string) (string, string) {
	re := regexp.MustCompile(`(?i)\s+as\s+`)
	parts := re.Split(raw, -1)
	if len(parts) == 2 {
		return strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])
	}
	fields := strings.Fields(raw)
	if len(fields) > 1 {
		expr := strings.Join(fields[:len(fields)-1], " ")
		alias := fields[len(fields)-1]
		if strings.Contains(expr, "(") && strings.Contains(expr, ")") {
			return expr, alias
		}
	}
	return raw, ""
}

func keywordIndex(lower, keyword string) int {
	re := regexp.MustCompile(`(?i)\b` + regexp.QuoteMeta(keyword) + `\b`)
	loc := re.FindStringIndex(lower)
	if loc == nil {
		return -1
	}
	return loc[0]
}

func clauseEnd(lower string, stopKeywords []string) int {
	end := len(lower)
	for _, keyword := range stopKeywords {
		if idx := keywordIndex(lower, keyword); idx != -1 && idx < end {
			end = idx
		}
	}
	return end
}

func splitIdentifiers(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		name := strings.TrimSpace(asciiLower(part))
		if name == "" {
			continue
		}
		out = append(out, name)
	}
	return out
}

func parseJoinCondition(raw string, lower string, topic string, alias string, joinTopic string, joinAlias string) (*JoinCondition, error) {
	joinIdx := keywordIndex(lower, "join")
	if joinIdx == -1 {
		return nil, nil
	}
	onIdx := keywordIndex(lower[joinIdx:], "on")
	if onIdx == -1 {
		return &JoinCondition{
			Left:  JoinExpr{Kind: JoinExprKey, Side: "left"},
			Right: JoinExpr{Kind: JoinExprKey, Side: "right"},
		}, nil
	}
	onIdx += joinIdx
	rest := raw[onIdx+len("on"):]
	restLower := lower[onIdx+len("on"):]
	end := clauseEnd(restLower, []string{"within", "last", "tail", "limit", "where", "group by", "order by", "scan"})
	expr := strings.TrimSpace(rest[:end])
	parts := strings.Split(expr, "=")
	if len(parts) != 2 {
		return nil, fmt.Errorf("join requires equality predicate")
	}
	left, err := parseJoinExpr(strings.TrimSpace(parts[0]), topic, alias, joinTopic, joinAlias)
	if err != nil {
		return nil, err
	}
	right, err := parseJoinExpr(strings.TrimSpace(parts[1]), topic, alias, joinTopic, joinAlias)
	if err != nil {
		return nil, err
	}
	return &JoinCondition{Left: left, Right: right}, nil
}

func parseJoinExpr(raw string, topic string, alias string, joinTopic string, joinAlias string) (JoinExpr, error) {
	if jsonValue := parseJSONValue(raw); jsonValue != nil {
		side := resolveJoinSide(jsonValue.Source, topic, alias, joinTopic, joinAlias)
		return JoinExpr{Kind: JoinExprJSON, Source: jsonValue.Source, Side: side, JSONPath: jsonValue.Path}, nil
	}
	source, column := parseColumnRef(raw)
	if column != "_key" {
		return JoinExpr{}, fmt.Errorf("join supports _key or json_value only")
	}
	side := resolveJoinSide(source, topic, alias, joinTopic, joinAlias)
	return JoinExpr{Kind: JoinExprKey, Source: source, Side: side}, nil
}

func resolveJoinSide(source string, topic string, alias string, joinTopic string, joinAlias string) string {
	switch source {
	case "", alias, topic:
		return "left"
	case joinAlias, joinTopic:
		return "right"
	default:
		return "left"
	}
}
