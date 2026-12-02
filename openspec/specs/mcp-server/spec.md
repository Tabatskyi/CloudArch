# mcp-server Specification

## Purpose

Exposes the distributed key-value store to AI agents over the Model Context Protocol (MCP) with strictly typed tool schemas, explicit authorization boundaries, and trace-correlated audit logging.

## Requirements

### Requirement: MCP Key-Value Tool Exposition
The MCP server SHALL expose `kv_exists`, `kv_create`, `kv_read`, and `kv_delete` tools with JSON Schema input definitions and structured error responses, proxying operations to the coordinator HTTP API.

#### Scenario: List available MCP tools
- **WHEN** an MCP client sends a `tools/list` request
- **THEN** the server returns schemas for `kv_exists`, `kv_create`, `kv_read`, and `kv_delete`

#### Scenario: Execute kv_create and kv_read tools
- **WHEN** an authorized MCP client invokes `kv_create` for a table, partition key, and value, followed by `kv_read`
- **THEN** `kv_create` persists the record via the coordinator and `kv_read` returns the stored record payload

#### Scenario: Execute kv_exists and kv_delete tools
- **WHEN** an authorized MCP client invokes `kv_exists` on an existing key, then `kv_delete`, then `kv_exists` again
- **THEN** the first `kv_exists` returns `exists: true`, `kv_delete` succeeds, and the second `kv_exists` returns `exists: false`

#### Scenario: Structured error on missing table or invalid input
- **WHEN** an MCP client invokes `kv_read` with missing required fields or for a non-existent table
- **THEN** the MCP server returns a structured tool error (`isError: true`) describing the validation or upstream failure without crashing

### Requirement: Agent Authorization and Capability Boundaries
The MCP server SHALL enforce scope-based authorization (`read`, `write`, `delete`) configured via API token/role policy, SHALL NOT expose administrative or cluster-control operations (such as table creation or shard registration), and SHALL reject unauthorized tool calls.

#### Scenario: Read-only agent blocked from mutating or deleting
- **WHEN** an agent authenticated with only the `read` scope invokes `kv_create` or `kv_delete`
- **THEN** the MCP server rejects the call with an authorization error and does not forward the request to the coordinator

#### Scenario: Administrative operations are not exposed
- **WHEN** an MCP client inspects available tools
- **THEN** no tool is exposed for creating tables, registering shards, or modifying quorum/cluster configuration

#### Scenario: Missing or invalid credentials rejected
- **WHEN** the MCP server is configured with token authentication and receives a request without a valid token
- **THEN** the server rejects the request as unauthorized

### Requirement: MCP Audit Logging and Data Framing
The MCP server SHALL emit a structured audit log entry with `trace_id`, agent identity, tool name, target table/key, and outcome for every tool invocation, and SHALL return stored values as structured data without executing embedded instructions.

#### Scenario: Audit log recorded for tool call
- **WHEN** an MCP client invokes `kv_read` or `kv_delete`
- **THEN** the MCP server logs a structured JSON audit record containing `trace_id`, `tool`, `table`, `partition_key`, and `outcome`, and forwards `X-Trace-ID` to the coordinator

### Requirement: Read-Only Table Discovery and Bounded Partition Query Tools
The MCP server SHALL expose `kv_list_tables` and `kv_query` tools gated under the `read` scope, capping `kv_query` results at a maximum of 100 records per call while continuing to exclude table creation and cluster-admin endpoints.

#### Scenario: List registered tables via kv_list_tables
- **WHEN** an authorized MCP client invokes `kv_list_tables`
- **THEN** the server returns the registered table definitions from the coordinator along with a `trace_id`

#### Scenario: Bounded partition query via kv_query
- **WHEN** an authorized MCP client invokes `kv_query` for a table and `partition_key` with `limit: 250`
- **THEN** the server caps the forwarded query limit at `100`, returns matching records with their versions and timestamps, and includes `trace_id`

#### Scenario: Unauthorized kv_query call rejected
- **WHEN** an MCP client missing the `read` scope or valid bearer token invokes `kv_list_tables` or `kv_query`
- **THEN** the MCP server rejects the call with an authorization error
