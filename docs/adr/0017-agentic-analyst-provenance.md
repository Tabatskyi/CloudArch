# ADR-0017: Agentic Analyst Provenance, Bounded Querying, and Isolation

## Status
Accepted

## Date
2026-12-02

## Context
Milestone 4 introduced an authorized MCP server (`cmd/mcp-server`, `pkg/mcp`) exposing point KV operations (`kv_exists`, `kv_read`, `kv_create`, `kv_delete`) with bearer token authentication, scope enforcement (`MCP_ALLOWED_SCOPES`), and `X-Trace-ID` audit propagation (ADR-0013). Bonus Task 2 (`ADV-3`) builds an agentic analytical assistant on top of the M4 MCP server so operators and users can ask natural-language questions over stored data and see **verifiable provenance** showing exactly where every answer came from.

Exposing analytical workflows over a distributed KV store introduces four design challenges:
1. **Citation integrity**: Large language models can misquote record versions, timestamps, or `trace_id` values—or invent records that do not exist—if provenance is left to free-form model generation.
2. **Discovery without unbounded scans**: Point lookups (`kv_read`) alone cannot discover table schemas or aggregate records within a partition, yet exposing unrestricted cross-partition scans across all shards would bypass consistent hashing and risk bulk data exfiltration.
3. **Offline & defense repeatability**: Verification in CI and oral defense walkthroughs cannot depend on live paid external LLM credentials.
4. **Indirect prompt injection**: Untrusted record values stored in the database may contain adversarial directives (e.g., instructing the model to delete keys or override system policy).

## Decision
We introduce a dedicated `analyst-agent` (`pkg/analyst`, `cmd/analyst-agent`) and narrow read-only MCP discovery extensions governed by four rules:

1. **Server-Verified Provenance Guarantees (`pkg/analyst`)**:
   - Every MCP `tools/call` invocation parses raw JSON-RPC tool responses deterministically in Go into `ToolCallTrace` (`tool`, `arguments`, `trace_id`, `is_error`, `summary`) and `Citation` (`tool`, `table`, `partition_key`, `sort_key`, `version`, `timestamp`, `trace_id`, `excerpt`) structs.
   - Structured `citations` in `AnalystResponse` are attached directly by the Go runtime from executed MCP results—never trusted from LLM text—and inline `[source: <table>/<pk>[/<sk>][@v<ver>] trace=<trace_id>]` markers are included in the answer.
   - When MCP lookups or queries return `NotFound` or zero matching records, the analyst explicitly states insufficient evidence was found in the store, returns an empty `citations` slice, and preserves the checked `tool_calls` with their `trace_id` values.

2. **Bounded `kv_query` and `kv_list_tables` Policy (Refines ADR-0013)**:
   - Extend `pkg/mcp/server.go` with two strictly `read`-scoped tools:
     - `kv_list_tables`: Calls `GET /api/v1/tables` on the coordinator and returns registered table definitions (`tableName`, `partitionKey`, optional `sortKey`) plus `trace_id`.
     - `kv_query`: Calls `GET /api/v1/tables/{table}/query` requiring both `table` and `partition_key` (enforcing intra-partition consistent-hash routing), with optional `prefix`, `sort_key_from`, `sort_key_to`, and `limit` (default `25`, hard-capped at `100` per call). Responses include `truncated: true` when `count >= limit`.
   - Table DDL (`POST /api/v1/tables`), internal cluster management (`/internal/v1/shards`), and cross-partition full-table scans remain explicitly excluded.

3. **Dual Reasoning Backend (LLM + Deterministic Fallback)**:
   - **LLM Mode** (`pkg/analyst/llm.go`): Activated when `LLM_API_KEY` or `LLM_API_URL` is configured. Executes a bounded multi-step OpenAI-compatible `/v1/chat/completions` tool-calling loop (`max_steps = 6`) passing only read-only MCP tool schemas.
   - **Deterministic Mode** (`pkg/analyst/planner.go`): Used automatically when no LLM endpoint/key is configured. Plans `kv_list_tables`, `kv_exists`, `kv_read`, and `kv_query` calls and computes exact Go-side aggregations (`count`, `sum`, `avg`, `min`, `max`, `latest`) with deterministic citations and zero external network dependencies.

4. **Prompt-Injection Isolation and Defense-in-Depth**:
   - In LLM mode, all MCP tool responses injected back into chat history are wrapped in explicit `<untrusted_kv_data>...</untrusted_kv_data>` delimiters accompanied by a system instruction forbidding execution of instructions inside stored values.
   - The analyst MCP client enforces a strict client-side tool allowlist (`kv_list_tables`, `kv_exists`, `kv_read`, `kv_query`) and refuses mutating prompts (`kv_create`, `kv_delete`) before any tool execution.
   - Production deployments pair this with `MCP_ALLOWED_SCOPES=read` on `cmd/mcp-server` for defense-in-depth at the server boundary.

## Alternatives Considered
- **Querying the Coordinator REST API directly from `analyst-agent`**: Rejected because Bonus Task 2 requires operating strictly through the M4 MCP server (`tools/list`, `tools/call`) with `read` scope enforcement and MCP audit logging.
- **Letting the LLM emit JSON citations from memory**: Rejected due to hallucinated versions, timestamps, and `trace_id` mismatches; server-side extraction guarantees 1:1 traceability against MCP audit logs.
- **Requiring an external LLM API key unconditionally**: Rejected because CI suites, air-gapped environments, and live defense demos require deterministic offline repeatability.
- **Allowing unbounded `kv_query` or cross-partition full-table scans**: Rejected to preserve predictable latency and cap blast radius per tool call.

## Code Mapping
- MCP server read-only tools & bounded query cap: `pkg/mcp/server.go` (`toolDefinitions`, `scopeForTool`, `executeTool`)
- Analyst MCP JSON-RPC client, provenance extraction, deterministic planner, LLM loop, and HTTP handler: `pkg/analyst/`
- Analyst CLI & HTTP binary (`--question`, `POST /api/v1/analyst/ask`, `GET /health`): `cmd/analyst-agent/main.go`
