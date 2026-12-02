package analyst

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/vasenka88/cloudarch/pkg/api"
)

// Citation identifies the exact store record (or table metadata) and MCP trace backing a claim.
type Citation struct {
	Tool         string `json:"tool"`
	Table        string `json:"table"`
	PartitionKey string `json:"partition_key,omitempty"`
	SortKey      string `json:"sort_key,omitempty"`
	Version      uint64 `json:"version,omitempty"`
	Timestamp    int64  `json:"timestamp,omitempty"`
	TraceID      string `json:"trace_id"`
	Excerpt      string `json:"excerpt"`
}

// ToolCallTrace records a single MCP tool invocation attempted by the analyst.
type ToolCallTrace struct {
	Tool      string         `json:"tool"`
	Arguments map[string]any `json:"arguments,omitempty"`
	TraceID   string         `json:"trace_id,omitempty"`
	IsError   bool           `json:"is_error,omitempty"`
	Summary   string         `json:"summary"`
}

// AnalystResponse is the structured output returned by the agent for CLI and HTTP callers.
type AnalystResponse struct {
	Question  string          `json:"question"`
	Answer    string          `json:"answer"`
	Citations []Citation      `json:"citations"`
	ToolCalls []ToolCallTrace `json:"tool_calls"`
	Mode      string          `json:"mode"`
}

// ToolSchema describes a read-only MCP tool definition exposed to the analyst or LLM.
type ToolSchema struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

// ToolExecution holds the parsed outcome and extracted provenance from one MCP tools/call invocation.
type ToolExecution struct {
	Tool           string
	Arguments      map[string]any
	RawText        string
	IsError        bool
	TraceID        string
	Citations      []Citation
	TableCitations []Citation
	Tables         []api.TableDefinition
	Records        []api.Record
	Exists         *bool
	Truncated      bool
	Summary        string
}

// FormatInlineCitation formats a Citation into a human-readable inline provenance tag.
func FormatInlineCitation(c Citation) string {
	var target strings.Builder
	target.WriteString(c.Table)
	if c.Tool != "kv_list_tables" && c.PartitionKey != "" {
		target.WriteByte('/')
		target.WriteString(c.PartitionKey)
		if c.SortKey != "" {
			target.WriteByte('/')
			target.WriteString(c.SortKey)
		}
	}
	if c.Version > 0 {
		target.WriteString(fmt.Sprintf("@v%d", c.Version))
	}
	if c.TraceID != "" {
		return fmt.Sprintf("[source: %s trace=%s]", target.String(), c.TraceID)
	}
	return fmt.Sprintf("[source: %s]", target.String())
}

// BuildExcerpt renders a stored record value as a compact bounded string for provenance citations.
func BuildExcerpt(val any, maxLen int) string {
	if maxLen <= 0 {
		maxLen = 160
	}
	var s string
	switch v := val.(type) {
	case nil:
		s = "null"
	case string:
		s = v
	default:
		b, err := json.Marshal(v)
		if err != nil {
			s = fmt.Sprintf("%v", v)
		} else {
			s = string(b)
		}
	}
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if len(s) > maxLen {
		if maxLen <= 3 {
			return s[:maxLen]
		}
		return s[:maxLen-3] + "..."
	}
	return s
}

func citationKey(c Citation) string {
	return fmt.Sprintf("%s|%s|%s|%s|%d|%s", c.Tool, c.Table, c.PartitionKey, c.SortKey, c.Version, c.TraceID)
}
