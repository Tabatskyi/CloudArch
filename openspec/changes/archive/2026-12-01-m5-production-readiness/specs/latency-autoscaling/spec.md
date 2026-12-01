# latency-autoscaling Specification

## Purpose

Provides latency-driven horizontal autoscaling for storage shards based on observed coordinator p99 request latency rather than CPU utilization, with stabilized scale-down cooldowns and bounded capacity limits.

## ADDED Requirements

### Requirement: Latency-Based Scale-Up Policy
The autoscaler SHALL evaluate coordinator p99 request latency from Prometheus metrics and SHALL provision and register a new shard group when p99 latency exceeds the configured scale-up threshold while below maximum shard capacity.

#### Scenario: Scale up on p99 latency breach
- **WHEN** the coordinator p99 latency exceeds the configured threshold for the evaluation window and active shard count is below `max_shards`
- **THEN** the autoscaler provisions a new shard replica group, registers it with the coordinator, and triggers rebalancing

#### Scenario: Respect maximum shard limit
- **WHEN** p99 latency exceeds the threshold while active shard count is already at `max_shards`
- **THEN** the autoscaler does not spawn additional shards and logs a capacity-ceiling event

### Requirement: Stabilized Scale-Down Policy
The autoscaler SHALL NOT scale down on transient traffic dips and SHALL remove a shard only after p99 latency remains continuously below the scale-down threshold for the configured cooldown window while above minimum shard capacity.

#### Scenario: Scale down after sustained low latency
- **WHEN** p99 latency stays below the scale-down threshold for the full cooldown duration and active shard count exceeds `min_shards`
- **THEN** the autoscaler drains the target shard's keys to remaining shards and deregisters it

#### Scenario: Suppress premature scale-down
- **WHEN** p99 latency drops below the scale-down threshold for less than the required cooldown window
- **THEN** the autoscaler retains the current shard count

### Requirement: Infrastructure Autoscaling Definition
The system SHALL include OpenTofu autoscaling policy templates defining p99 latency metric alarms and scale-out/scale-in policies for cloud shard deployments.

#### Scenario: Validate autoscaling IaC template
- **WHEN** `tofu validate` runs on the compute stack
- **THEN** the autoscaling resource definitions pass syntax and schema validation
