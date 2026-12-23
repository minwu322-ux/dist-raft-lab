# DistRaft Lab

![CI](https://github.com/minwu322-ux/dist-raft-lab/actions/workflows/ci.yml/badge.svg)
![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)

![Preview](docs/preview.png)

Interactive deterministic **Raft consensus simulator** and safety invariant verifier running in pure TypeScript.

## Features

- **Core Raft State Machine** (`src/core/raft.ts`): PreVote / RequestVote leader election, AppendEntries replication, InstallSnapshot compaction, `readIndex` quorum check, crash/restart recovery, and dynamic membership (`addNode` / `removeNode`, minimum 3-node quorum).
- **Fault-Injecting Network Simulator** (`src/core/network.ts`): Seeded packet loss, latency bounds, reordering, and arbitrary network partitions.
- **Formal Safety Verifier** (`src/core/verifier.ts`): Checks **Election Safety**, **Log Matching**, **Leader Completeness**, and **State Machine Safety** across every tick.
- **Chaos Fuzzing Suite**: 126 seeded randomized runs plus a 200-tick chaos scenario (partitions, leader crash/restart, concurrent writes) asserting all 4 invariants on every single tick.
- **Interactive UI**: Live cluster topology SVG with animated RPC flights, scenario preset selector (`Split-Brain Partition`, `Leader Crash & Re-Election`, `Lagging Follower InstallSnapshot`, `Pre-Vote vs Standard Term Storm`), `+ Node` / `鈭?Node`, **Snapshot**, **ReadIndex**, and recent RPC flight log.

## Quickstart

```bash
npm install
npm run dev       # Launch interactive Raft cluster UI
npm test          # Vitest suite (134 tests)
npm run build     # TypeScript check + production build
```

## Scope & Honest Boundaries

- Single-threaded deterministic simulator for visualizing and fuzz-testing Raft protocol mechanics 鈥?not a networked disk-backed production consensus daemon.
