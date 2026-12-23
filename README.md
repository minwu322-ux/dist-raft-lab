# DistRaft-Lab

An interactive, deterministic Raft consensus and network-chaos playground. Run locally to watch elections, log replication, failures, and live invariant checks.

## Quick start

- Node.js 22 and npm
- `npm install --no-audit --no-fund`
- `npm run dev` and open the local Vite address
- `npm run typecheck`, `npm test`, and `npm run build`

## Features

- Tick-driven leader election, RequestVote, AppendEntries, majority commit, crash/restart, and snapshot installation/compaction.
- Seeded network loss, latency, message reordering, and network partitions.
- Responsive cluster topology, node status/log strips, client write console, and checks for four Raft safety properties.
- Run continuously or advance the simulation one tick at a time. Click a node to crash or restart it; use the partition control to split or heal the links.

The simulator is an educational model, not a production Raft implementation. Its API is deterministic for a given call sequence and network seed. The chaos suite exercises 80 seeds across 2,400 ticks with invariant assertions.

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for module boundaries, state model, and safety assumptions.
