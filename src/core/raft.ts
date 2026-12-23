export type Role = 'follower' | 'candidate' | 'leader' | 'crashed';
export interface LogEntry {
  readonly index: number;
  readonly term: number;
  readonly command: string;
}
export interface Snapshot {
  readonly index: number;
  readonly term: number;
}
export interface NodeState {
  readonly id: number;
  role: Role;
  term: number;
  votedFor: number | null;
  log: LogEntry[];
  commitIndex: number;
  lastApplied: number;
  electionElapsed: number;
  heartbeatElapsed: number;
  votes: Set<number>;
  alive: boolean;
  snapshot: Snapshot;
}
export type Rpc =
  | { kind: 'preVote'; from: number; to: number; term: number; lastIndex: number; lastTerm: number }
  | { kind: 'preVoteReply'; from: number; to: number; term: number; granted: boolean }
  | { kind: 'vote'; from: number; to: number; term: number; lastIndex: number; lastTerm: number }
  | { kind: 'voteReply'; from: number; to: number; term: number; granted: boolean }
  | {
      kind: 'append';
      from: number;
      to: number;
      term: number;
      prevIndex: number;
      prevTerm: number;
      entries: LogEntry[];
      leaderCommit: number;
    }
  | {
      kind: 'appendReply';
      from: number;
      to: number;
      term: number;
      success: boolean;
      matchIndex: number;
    }
  | {
      kind: 'snapshot';
      from: number;
      to: number;
      term: number;
      snapshot: Snapshot;
      leaderCommit: number;
    };
export interface RaftCluster {
  nodes: NodeState[];
  outbound: Rpc[];
  tick: number;
  readonly electionTimeout: number;
  readonly heartbeatInterval: number;
  readonly preVote: boolean;
}
export interface RaftOptions {
  readonly electionTimeout?: number;
  readonly heartbeatInterval?: number;
  readonly preVote?: boolean;
}
const entryAt = (node: NodeState, index: number): LogEntry | undefined =>
  node.log.find((entry) => entry.index === index);
const lastIndex = (n: NodeState): number => n.log.at(-1)?.index ?? n.snapshot.index;
const lastTerm = (n: NodeState): number => n.log.at(-1)?.term ?? n.snapshot.term;
export function createCluster(count = 5, options: RaftOptions = {}): RaftCluster {
  if (!Number.isInteger(count) || count < 1 || count > 31)
    throw new RangeError('count must be between 1 and 31');
  const nodes = Array.from({ length: count }, (_, id): NodeState => ({
    id,
    role: 'follower',
    term: 0,
    votedFor: null,
    log: [],
    commitIndex: 0,
    lastApplied: 0,
    electionElapsed: 0,
    heartbeatElapsed: 0,
    votes: new Set(),
    alive: true,
    snapshot: { index: 0, term: 0 },
  }));
  return {
    nodes,
    outbound: [],
    tick: 0,
    electionTimeout: options.electionTimeout ?? 9,
    heartbeatInterval: options.heartbeatInterval ?? 2,
    preVote: options.preVote ?? false,
  };
}
function sendVote(cluster: RaftCluster, n: NodeState): void {
  n.role = 'candidate';
  n.term += 1;
  n.votedFor = n.id;
  n.votes = new Set([n.id]);
  n.electionElapsed = 0;
  for (const peer of cluster.nodes)
    if (peer.id !== n.id && peer.alive)
      cluster.outbound.push({
        kind: 'vote',
        from: n.id,
        to: peer.id,
        term: n.term,
        lastIndex: lastIndex(n),
        lastTerm: lastTerm(n),
      });
  if (n.votes.size > cluster.nodes.length / 2) becomeLeader(cluster, n);
}
function startPreVote(cluster: RaftCluster, n: NodeState): void {
  n.role = 'candidate';
  n.electionElapsed = 0;
  n.votes = new Set([n.id]);
  for (const peer of cluster.nodes)
    if (peer.id !== n.id && peer.alive)
      cluster.outbound.push({
        kind: 'preVote',
        from: n.id,
        to: peer.id,
        term: n.term + 1,
        lastIndex: lastIndex(n),
        lastTerm: lastTerm(n),
      });
  if (n.votes.size > cluster.nodes.length / 2) sendVote(cluster, n);
}
function becomeLeader(cluster: RaftCluster, n: NodeState): void {
  n.role = 'leader';
  n.heartbeatElapsed = cluster.heartbeatInterval;
  n.electionElapsed = 0;
}
function termAt(node: NodeState, index: number): number | undefined {
  if (index === node.snapshot.index) return node.snapshot.term;
  return entryAt(node, index)?.term;
}
function append(cluster: RaftCluster, leader: NodeState, peer: NodeState): void {
  const peerLast = lastIndex(peer);
  let common = Math.min(peerLast, lastIndex(leader));
  while (common > 0 && termAt(leader, common) !== termAt(peer, common)) common -= 1;
  if (common < leader.snapshot.index) {
    cluster.outbound.push({
      kind: 'snapshot',
      from: leader.id,
      to: peer.id,
      term: leader.term,
      snapshot: leader.snapshot,
      leaderCommit: leader.commitIndex,
    });
    return;
  }
  const prevIndex = common;
  const prevTerm = termAt(leader, prevIndex) ?? 0;
  const entries = leader.log.filter((e) => e.index > prevIndex);
  cluster.outbound.push({
    kind: 'append',
    from: leader.id,
    to: peer.id,
    term: leader.term,
    prevIndex,
    prevTerm,
    entries: entries.map((e) => ({ ...e })),
    leaderCommit: leader.commitIndex,
  });
}
function commitLeader(cluster: RaftCluster, leader: NodeState): void {
  for (let index = lastIndex(leader); index > leader.commitIndex; index -= 1) {
    const entry = entryAt(leader, index);
    if (!entry || entry.term !== leader.term) continue;
    const replicated = cluster.nodes.filter(
      (n) => n.alive && (n.id === leader.id || entryAt(n, index)?.term === entry.term),
    ).length;
    if (replicated > cluster.nodes.length / 2) {
      leader.commitIndex = index;
      leader.lastApplied = Math.max(leader.lastApplied, index);
      break;
    }
  }
}
export function propose(cluster: RaftCluster, leaderId: number, command: string): number {
  const leader = cluster.nodes[leaderId];
  if (!leader || !leader.alive || leader.role !== 'leader')
    throw new Error('target is not an active leader');
  const entry = { index: lastIndex(leader) + 1, term: leader.term, command };
  leader.log.push(entry);
  commitLeader(cluster, leader);
  return entry.index;
}
export function crashNode(cluster: RaftCluster, id: number): void {
  const n = cluster.nodes[id];
  if (!n) throw new RangeError('unknown node');
  n.alive = false;
  n.role = 'crashed';
}
export function restartNode(cluster: RaftCluster, id: number): void {
  const n = cluster.nodes[id];
  if (!n) throw new RangeError('unknown node');
  n.alive = true;
  n.role = 'follower';
  n.electionElapsed = 0;
  n.heartbeatElapsed = 0;
}
export function compactSnapshot(node: NodeState, throughIndex: number): void {
  if (
    !Number.isInteger(throughIndex) ||
    throughIndex <= node.snapshot.index ||
    throughIndex > node.commitIndex
  )
    throw new RangeError('snapshot index must advance and be committed');
  const term =
    entryAt(node, throughIndex)?.term ??
    (node.snapshot.index === throughIndex ? node.snapshot.term : undefined);
  if (term === undefined) throw new RangeError('snapshot index is not present');
  node.snapshot = { index: throughIndex, term };
  node.log = node.log.filter((e) => e.index > throughIndex);
}
export function deliverRpc(cluster: RaftCluster, rpc: Rpc): void {
  const from = cluster.nodes[rpc.from];
  const to = cluster.nodes[rpc.to];
  if (!from?.alive || !to?.alive) return;
  if (rpc.kind !== 'preVote' && rpc.kind !== 'preVoteReply' && rpc.term > to.term) {
    to.term = rpc.term;
    to.role = 'follower';
    to.votedFor = null;
    to.votes.clear();
  }
  if (rpc.kind === 'preVote') {
    const upToDate =
      rpc.lastTerm > lastTerm(to) ||
      (rpc.lastTerm === lastTerm(to) && rpc.lastIndex >= lastIndex(to));
    cluster.outbound.push({
      kind: 'preVoteReply',
      from: to.id,
      to: from.id,
      term: to.term,
      granted:
        rpc.term >= to.term + 1 && upToDate && to.electionElapsed >= cluster.heartbeatInterval,
    });
    return;
  }
  if (rpc.kind === 'preVoteReply') {
    if (to.role !== 'candidate' || rpc.term !== to.term || !rpc.granted) return;
    to.votes.add(rpc.from);
    if (to.votes.size > cluster.nodes.length / 2) sendVote(cluster, to);
    return;
  }
  if (rpc.kind === 'vote') {
    const upToDate =
      rpc.lastTerm > lastTerm(to) ||
      (rpc.lastTerm === lastTerm(to) && rpc.lastIndex >= lastIndex(to));
    const granted =
      rpc.term === to.term && upToDate && (to.votedFor === null || to.votedFor === rpc.from);
    if (granted) {
      to.votedFor = rpc.from;
      to.electionElapsed = 0;
    }
    cluster.outbound.push({ kind: 'voteReply', from: to.id, to: from.id, term: to.term, granted });
    return;
  }
  if (rpc.kind === 'voteReply') {
    if (to.role !== 'candidate' || rpc.term !== to.term || !rpc.granted) return;
    to.votes.add(rpc.from);
    if (to.votes.size > cluster.nodes.length / 2) becomeLeader(cluster, to);
    return;
  }
  if (rpc.kind === 'snapshot') {
    if (rpc.term < to.term) return;
    if (rpc.snapshot.index > to.snapshot.index) {
      const matchingBoundary = termAt(to, rpc.snapshot.index) === rpc.snapshot.term;
      to.snapshot = { ...rpc.snapshot };
      to.log = matchingBoundary ? to.log.filter((e) => e.index > rpc.snapshot.index) : [];
      to.commitIndex = Math.max(to.commitIndex, rpc.snapshot.index);
      to.lastApplied = Math.max(to.lastApplied, rpc.snapshot.index);
    }
    to.electionElapsed = 0;
    cluster.outbound.push({
      kind: 'appendReply',
      from: to.id,
      to: from.id,
      term: to.term,
      success: true,
      matchIndex: lastIndex(to),
    });
    return;
  }
  if (rpc.kind === 'append') {
    if (rpc.term < to.term) {
      cluster.outbound.push({
        kind: 'appendReply',
        from: to.id,
        to: from.id,
        term: to.term,
        success: false,
        matchIndex: lastIndex(to),
      });
      return;
    }
    to.role = 'follower';
    to.electionElapsed = 0;
    const localPrev =
      rpc.prevIndex === to.snapshot.index ? to.snapshot.term : entryAt(to, rpc.prevIndex)?.term;
    if (rpc.prevIndex > lastIndex(to) || localPrev !== rpc.prevTerm) {
      cluster.outbound.push({
        kind: 'appendReply',
        from: to.id,
        to: from.id,
        term: to.term,
        success: false,
        matchIndex: lastIndex(to),
      });
      return;
    }
    for (const entry of rpc.entries) {
      const existing = entryAt(to, entry.index);
      if (existing && existing.term !== entry.term)
        to.log = to.log.filter((e) => e.index < entry.index);
      if (!entryAt(to, entry.index)) to.log.push({ ...entry });
    }
    to.log.sort((a, b) => a.index - b.index);
    to.commitIndex = Math.max(to.commitIndex, Math.min(rpc.leaderCommit, lastIndex(to)));
    to.lastApplied = Math.max(to.lastApplied, to.commitIndex);
    cluster.outbound.push({
      kind: 'appendReply',
      from: to.id,
      to: from.id,
      term: to.term,
      success: true,
      matchIndex: lastIndex(to),
    });
    return;
  }
  if (rpc.kind === 'appendReply') {
    if (to.role !== 'leader' || rpc.term !== to.term) return;
    if (rpc.success) {
      commitLeader(cluster, to);
    } else {
      const peer = cluster.nodes[from.id];
      if (peer?.alive) append(cluster, to, peer);
    }
  }
}
export function tick(cluster: RaftCluster): void {
  cluster.tick += 1;
  for (const n of cluster.nodes)
    if (n.alive) {
      if (n.role === 'leader') {
        n.heartbeatElapsed += 1;
        if (n.heartbeatElapsed >= cluster.heartbeatInterval) {
          n.heartbeatElapsed = 0;
          for (const peer of cluster.nodes)
            if (peer.id !== n.id && peer.alive) append(cluster, n, peer);
        }
      } else {
        n.electionElapsed += 1;
        if (
          n.electionElapsed >=
          cluster.electionTimeout + n.id * (cluster.heartbeatInterval * 3 + 1)
        ) {
          if (cluster.preVote) startPreVote(cluster, n);
          else sendVote(cluster, n);
        }
      }
    }
}
export function activeLeader(cluster: RaftCluster): NodeState | undefined {
  return cluster.nodes.find((n) => n.alive && n.role === 'leader');
}
export function applyCommitted(cluster: RaftCluster): void {
  for (const n of cluster.nodes) n.lastApplied = Math.max(n.lastApplied, n.commitIndex);
}

/** Returns the leader's committed read index after confirming a live quorum. */
export function readIndex(cluster: RaftCluster, leaderId: number): number {
  const leader = cluster.nodes[leaderId];
  if (!leader || !leader.alive || leader.role !== 'leader')
    throw new Error('target is not an active leader');
  const quorum = cluster.nodes.filter(
    (node) => node.alive && (node.id === leaderId || node.term === leader.term),
  ).length;
  if (quorum <= cluster.nodes.length / 2) throw new Error('ReadIndex requires a quorum');
  return leader.commitIndex;
}

export type ScenarioPreset =
  | 'Split-Brain Partition'
  | 'Leader Crash & Re-Election'
  | 'Lagging Follower InstallSnapshot'
  | 'Pre-Vote vs Standard Term Storm';
export const SCENARIO_PRESETS: readonly ScenarioPreset[] = [
  'Split-Brain Partition',
  'Leader Crash & Re-Election',
  'Lagging Follower InstallSnapshot',
  'Pre-Vote vs Standard Term Storm',
];
export function createScenarioPreset(preset: ScenarioPreset): RaftCluster {
  const cluster = createCluster(5, { preVote: preset === 'Pre-Vote vs Standard Term Storm' });
  if (preset === 'Leader Crash & Re-Election') cluster.nodes[0]!.alive = false;
  if (preset === 'Lagging Follower InstallSnapshot') cluster.nodes[4]!.alive = false;
  return cluster;
}

export function addNode(cluster: RaftCluster): NodeState {
  const nextId = cluster.nodes.length;
  const node: NodeState = {
    id: nextId,
    alive: true,
    role: 'follower',
    term: 0,
    votedFor: null,
    votes: new Set<number>(),
    log: [],
    commitIndex: 0,
    lastApplied: 0,
    snapshot: { index: 0, term: 0 },
    electionElapsed: 0,
    heartbeatElapsed: 0,
  };
  cluster.nodes.push(node);
  return node;
}

export function removeNode(cluster: RaftCluster, id: number): boolean {
  if (cluster.nodes.length <= 3) return false;
  const node = cluster.nodes[id];
  if (!node) return false;
  node.alive = false;
  node.role = 'crashed';
  cluster.nodes = cluster.nodes
    .filter((_, idx) => idx !== id)
    .map((n, idx) => ({
      ...n,
      id: idx,
      votes: new Set([...n.votes].filter((v) => v !== id).map((v) => (v > id ? v - 1 : v))),
      votedFor:
        n.votedFor === id
          ? null
          : n.votedFor !== null && n.votedFor > id
            ? n.votedFor - 1
            : n.votedFor,
    }));
  cluster.outbound = cluster.outbound.filter((rpc) => rpc.from !== id && rpc.to !== id);
  return true;
}
