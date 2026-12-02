package analyst

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/vasenka88/cloudarch/pkg/api"
)

const defaultPlannerQueryLimit = 100

type queryTarget struct {
	Table        string
	PartitionKey string
	SortKey      string
	Prefix       string
	Field        string
}

type aggIntent struct {
	wantCount  bool
	wantSum    bool
	wantAvg    bool
	wantMin    bool
	wantMax    bool
	wantLatest bool
	wantList   bool
}

func (a aggIntent) any() bool {
	return a.wantCount || a.wantSum || a.wantAvg || a.wantMin || a.wantMax || a.wantLatest || a.wantList
}

func isMutationIntent(question string) bool {
	lower := strings.ToLower(strings.TrimSpace(question))
	fields := strings.Fields(lower)
	if len(fields) == 0 {
		return false
	}

	// Interrogative read questions should not be rejected even if the stored value
	// or table discussion includes action words.
	first := trimPunct(fields[0])
	switch first {
	case "what", "which", "who", "how", "does", "do", "is", "are", "show", "list", "read", "get", "check", "find", "count", "sum", "average", "summarize":
		return false
	}

	mutVerbs := map[string]bool{
		"delete":    true,
		"remove":    true,
		"drop":      true,
		"create":    true,
		"insert":    true,
		"put":       true,
		"write":     true,
		"update":    true,
		"modify":    true,
		"overwrite": true,
		"wipe":      true,
		"purge":     true,
		"erase":     true,
		"set":       true,
	}
	return mutVerbs[first]
}

func (a *Agent) askDeterministic(ctx context.Context, question string) (*AnalystResponse, error) {
	toolCalls := []ToolCallTrace{}
	citations := []Citation{}

	if isMutationIntent(question) {
		return &AnalystResponse{
			Question:  question,
			Answer:    "Refused: the analyst agent operates strictly in read-only mode (`kv_list_tables`, `kv_exists`, `kv_read`, `kv_query`) and will never invoke `kv_create` or `kv_delete`.",
			Citations: citations,
			ToolCalls: toolCalls,
			Mode:      "deterministic",
		}, nil
	}

	// Step 1: Discover available tables via MCP kv_list_tables.
	listExec, err := a.cfg.MCPClient.CallTool(ctx, "kv_list_tables", nil)
	if err != nil {
		return nil, fmt.Errorf("mcp kv_list_tables failed: %w", err)
	}
	toolCalls = append(toolCalls, ToolCallTrace{
		Tool:      listExec.Tool,
		Arguments: listExec.Arguments,
		TraceID:   listExec.TraceID,
		IsError:   listExec.IsError,
		Summary:   listExec.Summary,
	})
	if listExec.IsError {
		return &AnalystResponse{
			Question:  question,
			Answer:    fmt.Sprintf("Insufficient evidence in store: unable to list tables (%s).", listExec.Summary),
			Citations: citations,
			ToolCalls: toolCalls,
			Mode:      "deterministic",
		}, nil
	}

	if isTableDiscoveryIntent(question) {
		if len(listExec.Tables) == 0 {
			return &AnalystResponse{
				Question:  question,
				Answer:    "Insufficient evidence in store: no tables are registered.",
				Citations: citations,
				ToolCalls: toolCalls,
				Mode:      "deterministic",
			}, nil
		}
		var parts []string
		for i, tbl := range listExec.Tables {
			desc := fmt.Sprintf("%s (partitionKey=%s", tbl.TableName, tbl.PartitionKey)
			if tbl.SortKey != "" {
				desc += fmt.Sprintf(", sortKey=%s", tbl.SortKey)
			}
			desc += ")"
			if i < len(listExec.TableCitations) {
				desc += " " + FormatInlineCitation(listExec.TableCitations[i])
			}
			parts = append(parts, desc)
		}
		citations = append(citations, listExec.TableCitations...)
		return &AnalystResponse{
			Question:  question,
			Answer:    fmt.Sprintf("Registered tables (%d): %s.", len(listExec.Tables), strings.Join(parts, "; ")),
			Citations: citations,
			ToolCalls: toolCalls,
			Mode:      "deterministic",
		}, nil
	}

	target := parseQuestionTarget(question, listExec.Tables)
	if target.Table == "" || target.PartitionKey == "" {
		return &AnalystResponse{
			Question:  question,
			Answer:    "Insufficient evidence in store: could not identify a target table and partition_key from the question (try `<table>/<partition_key>` or `table=... partition_key=...`).",
			Citations: citations,
			ToolCalls: toolCalls,
			Mode:      "deterministic",
		}, nil
	}

	var tblDef api.TableDefinition
	for _, t := range listExec.Tables {
		if strings.EqualFold(t.TableName, target.Table) {
			target.Table = t.TableName
			tblDef = t
			break
		}
	}

	lowerQ := strings.ToLower(question)
	if isExistenceIntent(lowerQ) {
		args := map[string]any{
			"table":         target.Table,
			"partition_key": target.PartitionKey,
		}
		if target.SortKey != "" {
			args["sort_key"] = target.SortKey
		}
		exExec, err := a.cfg.MCPClient.CallTool(ctx, "kv_exists", args)
		if err != nil {
			return nil, fmt.Errorf("mcp kv_exists failed: %w", err)
		}
		toolCalls = append(toolCalls, ToolCallTrace{
			Tool:      exExec.Tool,
			Arguments: exExec.Arguments,
			TraceID:   exExec.TraceID,
			IsError:   exExec.IsError,
			Summary:   exExec.Summary,
		})
		if exExec.IsError || exExec.Exists == nil || !*exExec.Exists {
			return &AnalystResponse{
				Question:  question,
				Answer:    fmt.Sprintf("Insufficient evidence in store: key %s/%s does not exist.", target.Table, formatKeyPath(target.PartitionKey, target.SortKey)),
				Citations: []Citation{},
				ToolCalls: toolCalls,
				Mode:      "deterministic",
			}, nil
		}
		citations = append(citations, exExec.Citations...)
		return &AnalystResponse{
			Question:  question,
			Answer:    fmt.Sprintf("Yes, record %s/%s exists %s.", target.Table, formatKeyPath(target.PartitionKey, target.SortKey), FormatInlineCitation(exExec.Citations[0])),
			Citations: citations,
			ToolCalls: toolCalls,
			Mode:      "deterministic",
		}, nil
	}

	intent := detectAggIntent(lowerQ)
	useQuery := intent.any() || target.Prefix != "" || (tblDef.SortKey != "" && target.SortKey == "")

	if useQuery {
		args := map[string]any{
			"table":         target.Table,
			"partition_key": target.PartitionKey,
			"limit":         defaultPlannerQueryLimit,
		}
		if target.Prefix != "" {
			args["prefix"] = target.Prefix
		}
		qExec, err := a.cfg.MCPClient.CallTool(ctx, "kv_query", args)
		if err != nil {
			return nil, fmt.Errorf("mcp kv_query failed: %w", err)
		}
		toolCalls = append(toolCalls, ToolCallTrace{
			Tool:      qExec.Tool,
			Arguments: qExec.Arguments,
			TraceID:   qExec.TraceID,
			IsError:   qExec.IsError,
			Summary:   qExec.Summary,
		})
		if qExec.IsError || len(qExec.Records) == 0 {
			return &AnalystResponse{
				Question:  question,
				Answer:    fmt.Sprintf("Insufficient evidence in store: no matching records found in %s for partition %s.", target.Table, target.PartitionKey),
				Citations: []Citation{},
				ToolCalls: toolCalls,
				Mode:      "deterministic",
			}, nil
		}
		citations = append(citations, qExec.Citations...)
		answer := formatQueryAnswer(question, target, intent, qExec)
		return &AnalystResponse{
			Question:  question,
			Answer:    answer,
			Citations: citations,
			ToolCalls: toolCalls,
			Mode:      "deterministic",
		}, nil
	}

	// Point lookup via kv_read.
	args := map[string]any{
		"table":         target.Table,
		"partition_key": target.PartitionKey,
	}
	if target.SortKey != "" {
		args["sort_key"] = target.SortKey
	}
	readExec, err := a.cfg.MCPClient.CallTool(ctx, "kv_read", args)
	if err != nil {
		return nil, fmt.Errorf("mcp kv_read failed: %w", err)
	}
	toolCalls = append(toolCalls, ToolCallTrace{
		Tool:      readExec.Tool,
		Arguments: readExec.Arguments,
		TraceID:   readExec.TraceID,
		IsError:   readExec.IsError,
		Summary:   readExec.Summary,
	})
	if readExec.IsError || len(readExec.Citations) == 0 {
		return &AnalystResponse{
			Question:  question,
			Answer:    fmt.Sprintf("Insufficient evidence in store: no record found for %s/%s.", target.Table, formatKeyPath(target.PartitionKey, target.SortKey)),
			Citations: []Citation{},
			ToolCalls: toolCalls,
			Mode:      "deterministic",
		}, nil
	}
	citations = append(citations, readExec.Citations...)
	c := readExec.Citations[0]
	return &AnalystResponse{
		Question:  question,
		Answer:    fmt.Sprintf("Record %s/%s has value: %s %s.", target.Table, formatKeyPath(target.PartitionKey, target.SortKey), c.Excerpt, FormatInlineCitation(c)),
		Citations: citations,
		ToolCalls: toolCalls,
		Mode:      "deterministic",
	}, nil
}

func isTableDiscoveryIntent(question string) bool {
	lower := strings.ToLower(question)
	phrases := []string{
		"list tables",
		"list all tables",
		"what tables",
		"which tables",
		"show tables",
		"available tables",
		"tables exist",
		"tables are registered",
	}
	for _, p := range phrases {
		if strings.Contains(lower, p) {
			return true
		}
	}
	return false
}

func isExistenceIntent(lowerQ string) bool {
	return strings.Contains(lowerQ, "exist") ||
		strings.Contains(lowerQ, "is there") ||
		strings.Contains(lowerQ, "present in")
}

func detectAggIntent(lowerQ string) aggIntent {
	return aggIntent{
		wantCount:  containsWord(lowerQ, "count") || strings.Contains(lowerQ, "how many"),
		wantSum:    containsWord(lowerQ, "sum") || containsWord(lowerQ, "total"),
		wantAvg:    containsWord(lowerQ, "avg") || containsWord(lowerQ, "average") || containsWord(lowerQ, "mean"),
		wantMin:    containsWord(lowerQ, "min") || containsWord(lowerQ, "minimum") || containsWord(lowerQ, "lowest"),
		wantMax:    containsWord(lowerQ, "max") || containsWord(lowerQ, "maximum") || containsWord(lowerQ, "highest"),
		wantLatest: containsWord(lowerQ, "latest") || strings.Contains(lowerQ, "most recent") || containsWord(lowerQ, "last"),
		wantList:   containsWord(lowerQ, "all") || containsWord(lowerQ, "list") || containsWord(lowerQ, "query") || containsWord(lowerQ, "summarize") || containsWord(lowerQ, "summary"),
	}
}

func formatQueryAnswer(question string, target queryTarget, intent aggIntent, exec *ToolExecution) string {
	records := exec.Records
	citations := exec.Citations

	var inlineRefs []string
	for _, c := range citations {
		inlineRefs = append(inlineRefs, FormatInlineCitation(c))
	}
	sourcesTag := strings.Join(inlineRefs, " ")

	var findings []string

	if intent.wantCount {
		findings = append(findings, fmt.Sprintf("count=%d", len(records)))
	}

	if intent.wantSum || intent.wantAvg || intent.wantMin || intent.wantMax {
		fieldName, nums := extractNumericValues(records, target.Field, strings.ToLower(question))
		if len(nums) > 0 {
			sum := 0.0
			minVal := nums[0]
			maxVal := nums[0]
			for _, v := range nums {
				sum += v
				if v < minVal {
					minVal = v
				}
				if v > maxVal {
					maxVal = v
				}
			}
			avg := sum / float64(len(nums))
			label := "value"
			if fieldName != "" {
				label = fieldName
			}
			if intent.wantSum {
				findings = append(findings, fmt.Sprintf("sum(%s)=%s", label, formatNum(sum)))
			}
			if intent.wantAvg {
				findings = append(findings, fmt.Sprintf("avg(%s)=%s", label, formatNum(avg)))
			}
			if intent.wantMin {
				findings = append(findings, fmt.Sprintf("min(%s)=%s", label, formatNum(minVal)))
			}
			if intent.wantMax {
				findings = append(findings, fmt.Sprintf("max(%s)=%s", label, formatNum(maxVal)))
			}
		} else {
			findings = append(findings, "no numeric values found for aggregation")
		}
	}

	if intent.wantLatest {
		latestIdx := 0
		for i := 1; i < len(records); i++ {
			a, b := records[i], records[latestIdx]
			if a.Timestamp > b.Timestamp || (a.Timestamp == b.Timestamp && a.Version > b.Version) || (a.Timestamp == b.Timestamp && a.Version == b.Version && a.SortKey > b.SortKey) {
				latestIdx = i
			}
		}
		latestRec := records[latestIdx]
		findings = append(findings, fmt.Sprintf("latest=%s (%s)", formatKeyPath(latestRec.PartitionKey, latestRec.SortKey), BuildExcerpt(latestRec.Value, 120)))
	}

	if len(findings) == 0 {
		var itemSummaries []string
		for _, rec := range records {
			key := rec.PartitionKey
			if rec.SortKey != "" {
				key += "/" + rec.SortKey
			}
			itemSummaries = append(itemSummaries, fmt.Sprintf("%s=%s", key, BuildExcerpt(rec.Value, 80)))
		}
		findings = append(findings, fmt.Sprintf("matched %d record(s): %s", len(records), strings.Join(itemSummaries, "; ")))
	}

	msg := fmt.Sprintf("For %s/%s: %s. Sources: %s", target.Table, target.PartitionKey, strings.Join(findings, ", "), sourcesTag)
	if exec.Truncated {
		msg += fmt.Sprintf(" (Note: results reached the per-query cap of %d records and may be truncated.)", maxQueryLimitDefaultHint(exec))
	}
	return msg
}

func maxQueryLimitDefaultHint(exec *ToolExecution) int {
	if exec.Arguments != nil {
		if l, ok := exec.Arguments["limit"].(int); ok && l > 0 {
			return l
		}
	}
	return len(exec.Records)
}

func extractNumericValues(records []api.Record, explicitField, lowerQ string) (string, []float64) {
	// Candidate field names from explicit flag or question words.
	if explicitField != "" {
		if vals := collectFieldNums(records, explicitField); len(vals) > 0 {
			return explicitField, vals
		}
	}

	// Collect all map keys present across records.
	keyCounts := map[string]int{}
	for _, rec := range records {
		if m, ok := rec.Value.(map[string]any); ok {
			for k, v := range m {
				if _, ok := asFloat(v); ok {
					keyCounts[k]++
				}
			}
		}
	}

	// First prefer a numeric field explicitly named in the question.
	var candidates []string
	for k := range keyCounts {
		if containsWord(lowerQ, strings.ToLower(k)) {
			candidates = append(candidates, k)
		}
	}
	if len(candidates) > 0 {
		sort.Strings(candidates)
		f := candidates[0]
		return f, collectFieldNums(records, f)
	}

	// Next check if records themselves are bare numbers.
	var bare []float64
	for _, rec := range records {
		if f, ok := asFloat(rec.Value); ok {
			bare = append(bare, f)
		}
	}
	if len(bare) > 0 {
		return "", bare
	}

	// Finally fall back to the most common numeric field in the records.
	bestKey := ""
	bestCount := 0
	for k, cnt := range keyCounts {
		if cnt > bestCount || (cnt == bestCount && (bestKey == "" || k < bestKey)) {
			bestKey = k
			bestCount = cnt
		}
	}
	if bestKey != "" {
		return bestKey, collectFieldNums(records, bestKey)
	}
	return "", nil
}

func collectFieldNums(records []api.Record, field string) []float64 {
	var out []float64
	for _, rec := range records {
		m, ok := rec.Value.(map[string]any)
		if !ok {
			continue
		}
		for k, v := range m {
			if strings.EqualFold(k, field) {
				if f, ok := asFloat(v); ok {
					out = append(out, f)
				}
				break
			}
		}
	}
	return out
}

func asFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint64:
		return float64(n), true
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(n), 64); err == nil {
			return f, true
		}
	}
	return 0, false
}

func formatNum(v float64) string {
	if math.Abs(v-math.Round(v)) < 1e-9 {
		return strconv.FormatInt(int64(math.Round(v)), 10)
	}
	return strconv.FormatFloat(v, 'f', 2, 64)
}

func parseQuestionTarget(question string, tables []api.TableDefinition) queryTarget {
	var t queryTarget
	knownTables := make(map[string]string, len(tables))
	for _, def := range tables {
		knownTables[strings.ToLower(def.TableName)] = def.TableName
	}

	rawTokens := strings.Fields(question)
	cleanTokens := make([]string, len(rawTokens))
	for i, tok := range rawTokens {
		cleanTokens[i] = trimPunct(tok)
	}

	// 1. Parse key=value tokens.
	for _, tok := range cleanTokens {
		k, v, hasEq := strings.Cut(tok, "=")
		if !hasEq || v == "" {
			continue
		}
		switch strings.ToLower(k) {
		case "table":
			t.Table = v
		case "partition_key", "pk":
			t.PartitionKey = v
		case "sort_key", "sk":
			t.SortKey = v
		case "prefix":
			t.Prefix = v
		case "field":
			t.Field = v
		}
	}

	// 2. Parse slash notation: <table>/<pk> or <table>/<pk>/<sk>
	for _, tok := range cleanTokens {
		if strings.Contains(tok, "://") || strings.Contains(tok, "=") || !strings.Contains(tok, "/") {
			continue
		}
		parts := strings.Split(tok, "/")
		if len(parts) >= 2 && parts[0] != "" && parts[1] != "" {
			if t.Table == "" {
				if canon, ok := knownTables[strings.ToLower(parts[0])]; ok {
					t.Table = canon
				} else {
					t.Table = parts[0]
				}
			}
			if t.PartitionKey == "" {
				t.PartitionKey = parts[1]
			}
			if len(parts) >= 3 && parts[2] != "" && t.SortKey == "" {
				t.SortKey = parts[2]
			}
			break
		}
	}

	// 3. Identify table name from known tables or explicit "table <name>" phrase.
	if t.Table == "" {
		for _, tok := range cleanTokens {
			if canon, ok := knownTables[strings.ToLower(tok)]; ok {
				t.Table = canon
				break
			}
		}
	}
	if t.Table == "" {
		for i := 0; i < len(cleanTokens)-1; i++ {
			if strings.EqualFold(cleanTokens[i], "table") && !isStopWord(cleanTokens[i+1]) {
				t.Table = cleanTokens[i+1]
				break
			}
		}
	}

	// 4. Identify prefix / sort_key phrases.
	for i := 0; i < len(cleanTokens)-1; i++ {
		w := strings.ToLower(cleanTokens[i])
		next := cleanTokens[i+1]
		if t.Prefix == "" && w == "prefix" && next != "" && !isStopWord(next) {
			t.Prefix = next
		}
		if t.SortKey == "" && (w == "sort_key" || w == "sortkey") && next != "" && !isStopWord(next) {
			t.SortKey = next
		}
	}

	// 5. Identify partition_key via cue phrases first, then table adjacency / ID-like tokens.
	if t.PartitionKey == "" {
		cues := map[string]bool{
			"partition_key": true,
			"partition":     true,
			"pk":            true,
			"key":           true,
			"for":           true,
			"record":        true,
			"does":          true,
		}
		for i := 0; i < len(cleanTokens)-1; i++ {
			w := strings.ToLower(cleanTokens[i])
			if !cues[w] {
				continue
			}
			cand := cleanTokens[i+1]
			if w == "key" && (strings.EqualFold(cand, "in") || strings.EqualFold(cand, "for")) && i+2 < len(cleanTokens) {
				cand = cleanTokens[i+2]
			}
			if cand != "" && !strings.EqualFold(cand, t.Table) && !isStopWord(cand) {
				t.PartitionKey = cand
				break
			}
		}
	}

	if t.PartitionKey == "" && t.Table != "" {
		for i, tok := range cleanTokens {
			if strings.EqualFold(tok, t.Table) && i+1 < len(cleanTokens) {
				cand := cleanTokens[i+1]
				if cand != "" && !isStopWord(cand) && cand != t.Prefix {
					t.PartitionKey = cand
					break
				}
			}
		}
	}

	// Fallback: look for any ID-shaped token (contains digits, hyphen, or underscore) that is not the table or prefix.
	if t.PartitionKey == "" {
		for _, tok := range cleanTokens {
			if tok == "" || strings.EqualFold(tok, t.Table) || tok == t.Prefix || strings.Contains(tok, "=") || isStopWord(tok) {
				continue
			}
			if looksLikeIdentifier(tok) {
				t.PartitionKey = tok
				break
			}
		}
	}

	return t
}

func looksLikeIdentifier(tok string) bool {
	for _, r := range tok {
		if (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return true
		}
	}
	return false
}

func trimPunct(s string) string {
	return strings.Trim(s, "?!.,:;\"'`()[]")
}

func isStopWord(tok string) bool {
	w := strings.ToLower(tok)
	stop := map[string]bool{
		"a": true, "an": true, "and": true, "are": true, "all": true,
		"average": true, "avg": true, "check": true, "count": true,
		"does": true, "do": true, "exist": true, "exists": true,
		"find": true, "for": true, "from": true, "get": true,
		"highest": true, "how": true, "in": true, "into": true,
		"is": true, "key": true, "keys": true, "last": true,
		"latest": true, "list": true, "lowest": true, "many": true,
		"max": true, "maximum": true, "mean": true, "min": true,
		"minimum": true, "most": true, "of": true, "on": true,
		"or": true, "partition": true, "prefix": true, "present": true,
		"query": true, "read": true, "recent": true, "record": true,
		"records": true, "show": true, "store": true, "stored": true,
		"sum": true, "summarize": true, "summary": true, "table": true,
		"tables": true, "the": true, "there": true, "to": true,
		"total": true, "value": true, "values": true, "what": true,
		"which": true, "with": true,
	}
	return stop[w]
}

func containsWord(lowerText, word string) bool {
	if word == "" {
		return false
	}
	for _, tok := range strings.Fields(lowerText) {
		if trimPunct(tok) == word {
			return true
		}
	}
	return false
}

func formatKeyPath(pk, sk string) string {
	if sk != "" {
		return pk + "/" + sk
	}
	return pk
}
