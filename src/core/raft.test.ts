import { describe, expect, it } from 'vitest';
import {
  activeLeader,
  compactSnapshot,
  createCluster,
  crashNode,
  deliverRpc,
  propose,
  restartNode,
  tick,
  type Rpc,
} from './raft';
import { createNetwork, networkStep, partition, seededRandom } from './network';
import { verifyInvariants } from './verifier';
function simulate(seed: number, steps: number): void {
  const cluster = createCluster(5, { electionTimeout: 5 + (seed % 5), heartbeatInterval: 1 });
  const network = createNetwork(seed, {
    dropRate: (seed % 5) / 20,
    minLatency: 0,
    maxLatency: 3,
    reorder: seed % 2 === 0,
  });
  for (let i = 0; i < steps; i += 1) {
    tick(cluster);
    networkStep(network, cluster);
    if (i % 13 === 0) {
      const leader = activeLeader(cluster);
      if (leader) propose(cluster, leader.id, `s${seed}-${i}`);
    }
    if (i % 37 === 0 && i > 0) {
      const id = (seed + i) % 5;
      if (cluster.nodes[id]?.alive && id !== activeLeader(cluster)?.id) crashNode(cluster, id);
      else if (cluster.nodes[id] && !cluster.nodes[id].alive) restartNode(cluster, id);
    }
    expect(
      verifyInvariants(cluster).filter((x) => !x.passed),
      `seed ${seed} tick ${i}`,
    ).toEqual([]);
  }
}
describe('Raft deterministic state machine', () => {
  it('elects, replicates, commits, and applies writes', () => {
    const cluster = createCluster(3, { electionTimeout: 5, heartbeatInterval: 1 });
    const network = createNetwork(3);
    for (let i = 0; i < 18; i += 1) {
      tick(cluster);
      networkStep(network, cluster);
    }
    const leader = activeLeader(cluster);
    expect(
      leader,
      JSON.stringify({
        tick: cluster.tick,
        nodes: cluster.nodes.map((x) => ({
          id: x.id,
          role: x.role,
          term: x.term,
          votes: [...x.votes],
          elapsed: x.electionElapsed,
        })),
        pending: cluster.outbound,
        packets: network.packets,
      }),
    ).toBeDefined();
    const index = propose(cluster, leader!.id, 'hello');
    for (let i = 0; i < 10; i += 1) {
      tick(cluster);
      networkStep(network, cluster);
    }
    expect(leader?.commitIndex).toBeGreaterThanOrEqual(index);
    expect(verifyInvariants(cluster).every((x) => x.passed)).toBe(true);
  });
  it('rejects malformed sizes, invalid snapshot, and non-leader proposals', () => {
    expect(() => createCluster(0)).toThrow(RangeError);
    const cluster = createCluster(1);
    expect(() => propose(cluster, 0, 'x')).toThrow('target is not an active leader');
    expect(() => compactSnapshot(cluster.nodes[0]!, 1)).toThrow(RangeError);
  });
  it('maintains monotonically increasing terms when processing stale and newer RPCs', () => {
    const cluster = createCluster(2);
    const n = cluster.nodes[1]!;
    const rpc: Rpc = { kind: 'vote', from: 0, to: 1, term: 4, lastIndex: 0, lastTerm: 0 };
    deliverRpc(cluster, rpc);
    expect(n.term).toBe(4);
    deliverRpc(cluster, { ...rpc, term: 2 });
    expect(n.term).toBe(4);
  });
  it('compacts only committed entries and retains later entries', () => {
    const cluster = createCluster(1);
    const n = cluster.nodes[0]!;
    n.role = 'leader';
    n.term = 1;
    propose(cluster, 0, 'a');
    propose(cluster, 0, 'b');
    n.commitIndex = 2;
    compactSnapshot(n, 1);
    expect(n.snapshot).toEqual({ index: 1, term: 1 });
    expect(n.log.map((x) => x.command)).toEqual(['b']);
  });
  it.each(Array.from({ length: 126 }, (_, i) => i + 1))(
    'seeded chaos run %i maintains safety',
    (seed) => {
      simulate(seed, 30);
    },
  );
  it('provides deterministic random and symmetric partition membership', () => {
    const a = seededRandom(44);
    const b = seededRandom(44);
    expect(Array.from({ length: 5 }, a)).toEqual(Array.from({ length: 5 }, b));
    const network = createNetwork(1);
    const connected = partition(network, [
      [0, 1],
      [2, 3],
    ]);
    expect(connected(0, 1)).toBe(true);
    expect(connected(0, 2)).toBe(false);
    expect(connected(8, 9)).toBe(false);
  });
  it('rejects invalid network settings', () => {
    expect(() => createNetwork(1, { dropRate: 1.1 })).toThrow(RangeError);
    expect(() => createNetwork(1, { minLatency: 3, maxLatency: 1 })).toThrow(RangeError);
  });
});

describe('dynamic membership and 200-tick chaos fuzzing', () => {
  it('supports adding and removing nodes while respecting minimum quorum size', async () => {
    const { addNode, removeNode } = await import('./raft');
    const cluster = createCluster(3);
    expect(removeNode(cluster, 2)).toBe(false);
    const added = addNode(cluster);
    expect(added.id).toBe(3);
    expect(cluster.nodes).toHaveLength(4);
    expect(removeNode(cluster, 3)).toBe(true);
    expect(cluster.nodes).toHaveLength(3);
    expect(verifyInvariants(cluster).every((r) => r.passed)).toBe(true);
  });

  it('preserves all Raft safety invariants across a 200-tick chaos scenario', () => {
    const cluster = createCluster(5, { preVote: true });
    const net = createNetwork(2026, { minLatency: 1, maxLatency: 3, dropRate: 0.1, reorder: true });
    const rng = seededRandom(99);
    let groups: readonly (readonly number[])[] = [[0, 1, 2, 3, 4]];
    for (let t = 0; t < 200; t++) {
      if (t % 35 === 20) {
        groups = [
          [0, 1],
          [2, 3, 4],
        ];
      } else if (t % 35 === 30) {
        groups = [[0, 1, 2, 3, 4]];
      }
      if (t === 50) crashNode(cluster, 0);
      if (t === 90) restartNode(cluster, 0);
      const leader = activeLeader(cluster);
      if (leader && rng() < 0.35) {
        try {
          propose(cluster, leader.id, `cmd-${t}`);
        } catch {
          // leader stepped down
        }
      }
      tick(cluster);
      networkStep(net, cluster, partition(net, groups));
      const checks = verifyInvariants(cluster);
      expect(
        checks.every((c) => c.passed),
        `tick ${t}: ${JSON.stringify(checks.filter((c) => !c.passed))}`,
      ).toBe(true);
    }
  });
});

  it('catches up a lagging follower via InstallSnapshot RPC while keeping invariants green', () => {
    const cluster = createCluster(5, { preVote: true });
    const net = createNetwork(77, { minLatency: 1, maxLatency: 2, dropRate: 0 });
    const conn = partition(net, [[0, 1, 2, 3, 4]]);
    crashNode(cluster, 4);
    let leader = activeLeader(cluster);
    for (let t = 0; t < 60 && !leader; t++) {
      tick(cluster);
      networkStep(net, cluster, conn);
      leader = activeLeader(cluster);
    }
    expect(leader).toBeDefined();
    for (let i = 0; i < 5; i++) {
      propose(cluster, leader!.id, `k=${i}`);
      for (let t = 0; t < 6; t++) {
        tick(cluster);
        networkStep(net, cluster, conn);
      }
    }
    expect(leader!.commitIndex).toBeGreaterThanOrEqual(4);
    compactSnapshot(leader!, 4);
    restartNode(cluster, 4);
    for (let t = 0; t < 25; t++) {
      tick(cluster);
      networkStep(net, cluster, conn);
    }
    expect(cluster.nodes[4]!.snapshot.index).toBe(4);
    expect(cluster.nodes[4]!.commitIndex).toBeGreaterThanOrEqual(4);
    expect(verifyInvariants(cluster).every((r) => r.passed)).toBe(true);
  });
