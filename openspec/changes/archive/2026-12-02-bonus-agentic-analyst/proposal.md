# Proposal

## Why

Milestone 4 exposed the key-value store over an authorized MCP server (`cmd/mcp-server`), but no analytical agent exists to answer natural-language questions over stored data while proving where every fact originated. Bonus Task 2 (`ADV-3`) adds an Agentic Analyst that retrieves data strictly through the M4 MCP server and returns grounded answers with verifiable record-level and `trace_id`-linked provenance citations.

## What Changes

- **Read-Only Analytical Discovery Tools on M4 MCP Server**:
  - Extend `pkg/mcp` with two strictly `read`-scoped discovery tools: `kv_list_tables` (lists registered table names and partition/sort key schemas via `GET /api/v1/tables`) and bounded `kv_query` (intra-partition range/prefix lookup via `GET /api/v1/tables/{table}/query`, default limit 25, max cap 100).
  - Keep all table DDL (`POST /api/v1/tables`) and cluster-admin (`/internal/v1/shards`) endpoints excluded and preserve existing `MCP_AUTH_TOKEN` and `MCP_ALLOWED_SCOPES` enforcement.
- **Agentic Analyst with Provenance Citations (`pkg/analyst`, `cmd/analyst-agent`)**:
  - Implement an MCP JSON-RPC 2.0 client (`pkg/analyst/mcp_client.go`) communicating with the M4 MCP server (over HTTP JSON-RPC or stdio) using read-only authorization.
  - Implement a multi-step analyst engine (`pkg/analyst/analyst.go`) supporting:
    - Pluggable OpenAI-compatible LLM tool-calling (`LLM_API_URL`, `LLM_API_KEY`, `LLM_MODEL` — compatible with OpenAI, Gemini OpenAI-compat, and local Ollama).
    - Deterministic offline planner fallback when no external LLM key is provided, ensuring offline demos, CI, and defense walkthroughs run reliably without external API dependencies.
  - Enforce verifiable **provenance citations** (`tool`, `table`, `partition_key`, `sort_key`, `version`, `timestamp`, `trace_id`, `excerpt`) on every answer, explicit insufficient-evidence responses when no matching records exist, and untrusted-data framing to defend against prompt injection.
- **CLI & HTTP Interface + ADR + Docs**:
  - Add `cmd/analyst-agent` exposing both CLI (`--question` / interactive) and HTTP (`POST /api/v1/analyst/ask`, `GET /health`) interfaces.
  - Document provenance, bounded query, and prompt-injection decisions in `docs/adr/0017-agentic-analyst-provenance.md` and update `README.md`.

## Capabilities

### New Capabilities
- `agentic-analyst`: Question-answering agent that retrieves data exclusively through the M4 MCP server, synthesizes grounded answers via a pluggable LLM or deterministic planner, and attaches verifiable record-level and `trace_id` provenance citations.

### Modified Capabilities
- `mcp-server`: Add strictly `read`-scoped `kv_list_tables` and bounded `kv_query` (max limit 100) tools to support analytical discovery without granting write or DDL permissions.

## Impact

- **Code**: `pkg/mcp` (2 new read-only tools), new `pkg/analyst`, new `cmd/analyst-agent`.
- **Docs**: `docs/adr/0017-agentic-analyst-provenance.md`, updated `README.md`.
- **Deployment (Optional/Local)**: `Dockerfile`, `scripts/dev-up.sh` can optionally include `analyst-agent` alongside `mcp-server`.
