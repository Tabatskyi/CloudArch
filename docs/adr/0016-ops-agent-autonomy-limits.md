# ADR-0016: Ops Agent Autonomy Limits and Human Approval Gate

## Status
Accepted

## Date
2026-12-01

## Context
Milestone 5 introduces an automated Ops Agent that consumes Prometheus metrics and Alertmanager alerts to recommend operational remediations (`scale_up`, `scale_down`, `rebalance`). Allowing an autonomous agent to unilaterally terminate shard instances, drain data, or provision paid cloud compute creates severe operational and financial risks (data loss from premature scale-down, runaway AWS billing from feedback-loop scale-up, or thrashing during transient alerts).

## Decision
We constrain the Ops Agent to an **Advisor-with-Human-Approval-Gate** architecture:

1. **Autonomous Diagnosis Only**:
   - The Ops Agent may freely scrape `/metrics`, inspect alerts, compute p99 latency / error rates / shard key skew (`(max - min) / avg`), and synthesize `Proposal` records (`scale_up`, `scale_down`, `rebalance`, `noop`) with human-readable reasoning.
2. **Mandatory Human Approval Gate**:
   - Every state-changing proposal is created in `pending_approval` state.
   - The Ops Agent **never** executes `scale_up`, `scale_down`, or `rebalance` automatically.
   - Execution occurs only after an authenticated operator explicitly calls `POST /api/v1/ops/proposals/{id}/approve`. Calls to `POST /api/v1/ops/proposals/{id}/reject` permanently cancel the proposal.
3. **Bounded Action Vocabulary**:
   - Proposals are strictly typed enums (`scale_up`, `scale_down`, `rebalance`, `noop`); the agent cannot emit arbitrary shell commands, IAM changes, or table deletions.

## Rationale
- Eliminates catastrophic blast radius from noisy metrics or LLM/heuristic misdiagnosis while preserving rapid, reasoned remediation for operators.
- Satisfies M5's requirement for an Ops Agent with a human-in-the-loop safety boundary.

## Alternatives Considered
- **Fully Autonomous Remediation**: Rejected due to risk of scale-down data loss during transient metric dips and unbounded cloud cost spikes.
- **Alert-only Passive Reporting**: Rejected because operators still benefit from pre-computed diagnostic reasoning and one-click approved execution.

## Code Mapping
- Proposal engine & approval workflow: `pkg/opsagent/agent.go`
- Ops Agent HTTP control API: `cmd/ops-agent/main.go`
