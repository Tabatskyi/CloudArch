# Tasks

## 1. Architecture Decision Record & MCP Read-Only Tools

- [ ] 1.1 Write `docs/adr/0017-agentic-analyst-provenance.md` covering provenance guarantees, bounded `kv_query` policy, LLM + deterministic fallback, and prompt-injection mitigation; verify rationale, alternatives, and code mapping
- [ ] 1.2 Extend `pkg/mcp/server.go` (`toolDefinitions`, `scopeForTool`, per-tool validation in `executeTool`) with `kv_list_tables` and bounded `kv_query` (max `limit=100`, `read` scope, `trace_id` audit logging); verify with `go test -race ./pkg/mcp/...`

## 2. MCP Client & Provenance Engine (`pkg/analyst`)

- [ ] 2.1 Implement `pkg/analyst/mcp_client.go` speaking MCP JSON-RPC 2.0 (`initialize`, `tools/list`, `tools/call`) over HTTP (with Bearer token) and in-process/stdio transport, extracting `trace_id` and raw records into structured `Citation` and `ToolCallTrace` structs; verify with `go test -race ./pkg/analyst/...`
- [ ] 2.2 Implement `pkg/analyst/planner.go` deterministic offline analyst supporting table discovery (`kv_list_tables`), existence checks (`kv_exists`), point lookups (`kv_read`), and partition queries/aggregations (`count`, `sum`, `avg`, `min`/`max`, `latest` via `kv_query`) with inline `[source: ...]` citations and insufficient-evidence handling; verify with unit tests in `go test -race ./pkg/analyst/...`
- [ ] 2.3 Implement `pkg/analyst/llm.go` OpenAI-compatible `/v1/chat/completions` multi-step tool-calling loop (`max_steps=6`, untrusted-data framing of MCP outputs, server-side provenance attachment from real tool outputs, and prompt-injection test with mocked LLM); verify with `go test -race ./pkg/analyst/...`

## 3. Analyst Binary & Interfaces (`cmd/analyst-agent`)

- [ ] 3.1 Implement `cmd/analyst-agent/main.go` supporting CLI mode (`--question`) and HTTP API (`POST /api/v1/analyst/ask`, `GET /health`), reading `MCP_URL`, `MCP_AUTH_TOKEN`, `LLM_API_URL`, `LLM_API_KEY`, `LLM_MODEL`; verify build and HTTP/CLI execution against a live coordinator + MCP server

## 4. Integration Verification & Documentation

- [ ] 4.1 Add an end-to-end integration test in `pkg/analyst/integration_test.go` spinning up real shards + coordinator + read-only `mcp.Server` + `analyst.Agent`, verifying grounded Q&A, citation accuracy (`table`, `partition_key`, `version`, `trace_id`), prompt-injection isolation, and running `gofmt -l .`, `go vet ./...`, and `go test -race ./...`
- [ ] 4.2 Update `README.md` (and `Dockerfile` / `scripts/dev-up.sh` if appropriate) with Bonus Task 2 usage examples for both offline and LLM-backed analyst queries
