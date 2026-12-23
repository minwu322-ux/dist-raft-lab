# Architecture

```text
src/core/raft.ts       deterministic Raft state machine and RPC protocol
src/core/network.ts    seeded transport, latency/drop/reorder, partitions
src/core/verifier.ts   safety invariant inspection
src/web/App.tsx        interactive React cluster visualizer
src/main.tsx           browser entry point
```

## State and transition model

The core owns mutable in-memory node state, but all transition inputs are explicit: `tick`, `deliverRpc`, `propose`, crash/restart, and snapshot compaction. A cluster tracks term, role, vote, log, commit/applied indexes, and snapshot boundary. The transport drains the cluster's outbound RPC queue, schedules packets against the cluster tick, and delivers only packets whose endpoints remain connected and alive. A seeded PRNG makes configured loss, jitter, and reordering repeatable.

Election deadlines are staggered by node id to avoid deterministic split votes. A vote is granted only for an up-to-date log and at most one candidate per term. Leaders count their own log toward quorum and advance commit only for entries from their current term. AppendEntries checks the previous index/term, truncates conflicting suffixes, and advances follower commit no further than the local log. A follower behind a leader's compacted boundary receives InstallSnapshot.

## Invariants

The verifier inspects election safety (one leader per term), matching shared log prefixes, leader completeness for committed entries, and state-machine safety (no conflicting committed commands at one index). These are continuously tested under seeded transport perturbations. The harness checks safety rather than liveness during partitions; progress requires a connected majority and eventual packet delivery.

## UI boundary

React owns controls and presentation only. It invokes the pure simulation modules and redraws after each tick or action. SVG topology and status rendering derive from cluster state; there is no server, persistence, or remote service.

## Scope

This is a compact teaching simulator, not a formal verification artifact or production consensus library. It omits membership changes, durable storage, client deduplication, and real parallel message delivery.
