# Spec Delta

## ADDED Requirements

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
