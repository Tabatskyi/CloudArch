# Milestone 5 — AI Architectural Critique & Defense

## Critique 1: Coordinator Single-Point Rebalancing Lock & Full-Key Export
- **AI Critique**: Fetching `GET /internal/v1/export` over HTTP in a single JSON array from every source shard during `Rebalance` will exhaust coordinator memory if shards hold millions of records, and a coordinator crash mid-migration leaves partially copied keys without automatic cleanup.
- **Response (Partially Accepted — Scoped to Prototype)**: Accepted that production clusters with gigabytes per shard would require cursor-paginated streaming exports (e.g. gRPC server streaming) and persistent migration checkpoints. For our M5 scale (hundreds to tens of thousands of in-memory records), `ExportAll` + selective copy + post-copy `PurgeKeys` is simple, fast (<50ms for hundreds of keys), and failure-safe on crash because source shards are only purged *after* destination writes succeed (and destination writes carry LWW timestamps).

## Critique 2: Aggressive Scale-Down Risks & Cooldown Window
- **AI Critique**: Scaling down a stateful storage shard requires draining all keys back to remaining shards. If the scale-down policy triggers too eagerly during a brief traffic lull, the cluster wastes bandwidth draining data right before the next spike.
- **Response (Accepted — Mitigated by Design)**: That is precisely why ADR-0014 enforces asymmetric hysteresis (`p99 > 50ms` for scale-up vs `p99 < 15ms` for scale-down), a mandatory sustained cooldown (`5m` in production / `300s` in `infra/compute/autoscaling.tf`), and a `min_shards = 2` floor. Furthermore, `DrainAndRemoveShard` copies all keys to surviving shards before removing the node from the ring.

## Critique 3: Heuristic Ops Agent vs. LLM-Backed Reasoning
- **AI Critique**: The Ops Agent uses deterministic threshold/skew rules (`p99 > 50ms`, `skew > 0.25`) rather than an LLM, which limits open-ended root-cause correlation across unstructured logs.
- **Response (Refuted for Reliability, Extensible)**: Deterministic SLI evaluation produces reproducible, auditable, sub-millisecond proposals (`scale_up`, `scale_down`, `rebalance`, `noop`) with zero hallucination risk or external API latency, while still enforcing the mandatory human approval gate (`pending_approval` → `approved`/`rejected`) documented in ADR-0016. An LLM summarizer can easily enrich `Proposal.Reason` on top of the same approval state machine.
