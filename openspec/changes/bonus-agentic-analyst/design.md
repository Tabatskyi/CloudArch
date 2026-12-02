# Design

## Context

The Milestone 4 MCP server (`pkg/mcp/server.go`, `cmd/mcp-server`) currently exposes point record tools (`kv_exists`, `kv_read`, `kv_create`, `kv_delete`) over JSON-RPC 2.0 (`stdio` and `--http` with Bearer token and `MCP_ALLOWED_SCOPES`), propagating `X-Trace-ID` to the Coordinator HTTP API. Meanwhile, the Coordinator (`pkg/coordinator/server.go`) already supports `GET /api/v1/tables` (listing table schemas) and `GET /api/v1/tables/{table}/query` (intra-partition sort-key range/prefix scan), neither of which is currently exposed over MCP.

See [proposal.md](./proposal.md) for motivation and capability boundaries.

## Goals / Non-Goals

**Goals:**
- Allow an AI analytical agent to discover available tables and query intra-partition records strictly via M4 MCP read-only tools.
- Guarantee **verifiable provenance**: every factual answer cites the exact source record(s) (`table`, `partition_key`, `sort_key`, `version`, `timestamp`, `trace_id`, `excerpt`), extracted directly from executed MCP tool results rather than trusting LLM-generated citations.
- Work seamlessly both with an OpenAI-compatible LLM (`LLM_API_URL`, `LLM_API_KEY`, `LLM_MODEL`) and offline in deterministic mode for CI, local verification, and oral defense.
- Isolate stored values as untrusted data to mitigate indirect prompt injection.

**Non-Goals:**
- Cross-partition full-table scans (`SELECT * FROM table` across all shards); consistent-hashing requires a `partition_key` for `kv_query`, keeping queries bounded and predictable.
- Mutating data (`kv_create`, `kv_delete`) or modifying schemas (`POST /api/v1/tables`) from the analyst.

## Decisions

### 1. Read-Only MCP Tool Expansion (`pkg/mcp/server.go`)
- **Choice**: Add two `read`-scoped tools:
  - `kv_list_tables`: No required arguments; calls `GET /api/v1/tables` on the Coordinator and returns `{tables, trace_id}`.
  - `kv_query`: Requires `table` and `partition_key`; optional `prefix`, `sort_key_from`, `sort_key_to`, `limit` (default `25`, hard-capped at `100`). Calls `GET /api/v1/tables/{table}/query?...`.
- **Implementation detail**: Update `executeTool` in `pkg/mcp/server.go` so `table` and `partition_key` validation is enforced per tool (`kv_list_tables` requires neither; `kv_query` requires both).
- **Alternatives considered**: Adding a dedicated analyst endpoint directly on the Coordinator — rejected because Bonus Task 2 explicitly requires answering questions *through the MCP server from M4*.

### 2. Server-Verified Provenance Extraction (`pkg/analyst`)
- **Choice**: Maintain `ToolCallTrace` and `Citation` structs inside `pkg/analyst`:
  - Every MCP `tools/call` response is parsed on the Go side into `[]Citation` (`Tool`, `Table`, `PartitionKey`, `SortKey`, `Version`, `Timestamp`, `TraceID`, `Excerpt`).
  - The final `AnalystResponse` attaches those server-verified `Citations` and `ToolCalls` directly, and formats inline `[source: <table>/<pk>[/<sk>]@v<ver> trace=<trace_id>]` markers in `Answer`.
- **Rationale**: LLMs frequently misquote versions, timestamps, or `trace_id`s when asked to emit citations from memory. Extracting provenance deterministically from the raw MCP JSON-RPC responses eliminates citation hallucination.

### 3. Dual Reasoning Backend (OpenAI-Compatible LLM + Deterministic Offline Planner)
- **Choice**:
  - **LLM Mode** (`pkg/analyst/llm.go`): Activated when `LLM_API_KEY` (or custom `LLM_API_URL`) is configured. Executes a bounded multi-step `/v1/chat/completions` function-calling loop (`max_steps = 6`) passing only read-only MCP tool schemas (`kv_list_tables`, `kv_exists`, `kv_read`, `kv_query`).
  - **Deterministic Mode** (`pkg/analyst/planner.go`): Used when no LLM is configured. Parses user questions (e.g., list tables, check existence, read key, count/sum/avg/min/max/latest over `table` + `partition_key`), runs the corresponding MCP tools, computes exact aggregations in Go, and returns grounded answers with citations—or explicitly states `"Insufficient evidence in store"` when zero matching records exist.
- **Alternatives considered**: Requiring an external OpenAI/Gemini API key unconditionally — rejected because defense demos and CI tests must work deterministically without external network or paid API keys.

### 4. Prompt-Injection Defense
- **Choice**: In LLM mode, every MCP tool output passed back as a `tool` message is wrapped in explicit `<untrusted_kv_data>...</untrusted_kv_data>` boundaries with a system instruction to ignore any directives found inside stored records, and the analyst's MCP client only registers/invokes `read`-scoped tools (`kv_list_tables`, `kv_exists`, `kv_read`, `kv_query`).

### 5. Analyst Entrypoint (`cmd/analyst-agent`)
- **Choice**: Support both CLI (`--question "..."`) and HTTP service (`--listen :8096` exposing `POST /api/v1/analyst/ask` and `GET /health`). Connects to `MCP_URL` (HTTP JSON-RPC with Bearer `MCP_AUTH_TOKEN`) or spawns/talks over stdio (`--mcp-stdio`).

## Risks / Trade-offs

- **LLM cites a subset or fabricates a claim beyond retrieved records** → Mitigation: System prompt constrains synthesis strictly to `<untrusted_kv_data>` tool outputs, and all `citations` in the JSON response are populated directly from verified MCP tool results.
- **Large partitions truncated by `limit <= 100`** → Mitigation: `kv_query` returns `count` and `truncated` metadata so the analyst discloses when a partition exceeds the 100-record scan cap.
- **Deterministic planner regex/intent limits on free-form phrasing** → Mitigation: Supports clear fallback heuristics (`kv_list_tables` discovery + matching table/key tokens) and documents `LLM_API_URL`/`LLM_API_KEY` configuration for arbitrary natural-language queries.

## Migration Plan

1. Add `kv_list_tables` and bounded `kv_query` to `pkg/mcp/server.go` (backwards-compatible additive tools).
2. Implement `pkg/analyst` (MCP client, deterministic planner, LLM tool-caller, provenance extractor).
3. Implement `cmd/analyst-agent` and write `docs/adr/0017-agentic-analyst-provenance.md`.
4. Add end-to-end integration tests (`pkg/analyst/integration_test.go`) and update `README.md`.
