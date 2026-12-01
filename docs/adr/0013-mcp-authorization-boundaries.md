# ADR-0013: MCP Server Agent Authorization and Capability Boundaries

## Status
Accepted

## Date
2026-12-01

## Context
Milestone 4 requires exposing the key-value store to AI agents via the Model Context Protocol (MCP). Giving an autonomous LLM agent unrestricted access to storage and cluster control planes introduces significant risks: accidental or malicious table deletion, cluster topology tampering, unauthorized data exfiltration, and indirect prompt injection from untrusted values stored in the database.

## Decision
We expose the store through a dedicated MCP server (`cmd/mcp-server`, `pkg/mcp`) with strict capability boundaries, scope-based authorization, and untrusted-data framing:

1. **Allowed Tools (Data-Plane Only)**:
   - `kv_exists` (`read` scope) — check key existence.
   - `kv_read` (`read` scope) — retrieve a record by table, partition key, and optional sort key.
   - `kv_create` (`write` scope) — insert or update a record.
   - `kv_delete` (`delete` scope) — delete a record (creates a tombstone).
2. **Explicitly Excluded Operations**:
   - Table schema DDL (`POST /api/v1/tables`) — agents cannot create or alter tables.
   - Internal cluster management (`/internal/v1/shards`) — agents cannot register, deregister, or manipulate shard topology.
   - Bulk partition scans (`GET /api/v1/tables/{table}/query`) — omitted from default MCP tools to limit bulk data exfiltration; only point operations are exposed.
3. **Authentication & Scope Enforcement**:
   - In HTTP/SSE mode (`--http`), requests MUST present `Authorization: Bearer <MCP_AUTH_TOKEN>`.
   - `MCP_ALLOWED_SCOPES` (comma-separated, default `read,write`) controls which tool categories are permitted. Notably, `delete` is **disabled by default** and must be explicitly granted (`MCP_ALLOWED_SCOPES=read,write,delete`) when destructive agent access is desired.
4. **Prompt Injection Mitigation & Auditability**:
   - All `kv_read` responses return stored values strictly inside a structured JSON data envelope, never as raw executable instructions.
   - Every tool invocation emits a structured JSON audit log (`trace_id`, `tool`, `table`, `partition_key`, `outcome`) and forwards `X-Trace-ID` to the coordinator.

## Alternatives Considered
- **Embedding MCP directly inside the Coordinator HTTP server**: Rejected to preserve blast-radius isolation; keeping `cmd/mcp-server` separate allows independent deployment, token rotation, and local `stdio` usage with Claude Desktop / Q CLI.
- **Read-only MCP (`kv_exists`, `kv_read` only)**: Rejected because M4 explicitly requires `EXISTS / CREATE / READ / DELETE` tools; instead, scope-based gating gives operators a read-only or no-delete profile via `MCP_ALLOWED_SCOPES`.

## Code Mapping
- MCP server implementation & auth middleware: `pkg/mcp/`
- MCP binary (`stdio` & `--http`): `cmd/mcp-server/main.go`
