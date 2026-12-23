import type { RaftCluster } from './raft';
export interface InvariantResult {
  readonly name:
    'Election Safety' | 'Log Matching' | 'Leader Completeness' | 'State Machine Safety';
  readonly passed: boolean;
  readonly detail: string;
}
export function verifyInvariants(cluster: RaftCluster): readonly InvariantResult[] {
  const leaders = cluster.nodes.filter((n) => n.alive && n.role === 'leader');
  const election = leaders.every((leader, index) =>
    leaders.slice(index + 1).every((other) => other.term !== leader.term),
  );
  let matching = true;
  for (const left of cluster.nodes)
    for (const right of cluster.nodes) {
      const shared = left.log.filter((entry) =>
        right.log.some(
          (candidate) => candidate.index === entry.index && candidate.term === entry.term,
        ),
      );
      if (
        shared.some((entry) =>
          left.log.some(
            (x) =>
              x.index < entry.index &&
              right.log.some((y) => y.index === x.index && y.term !== x.term),
          ),
        )
      )
        matching = false;
    }
  const committedEntries = cluster.nodes.flatMap((n) =>
    n.log.filter((entry) => entry.index <= n.commitIndex).map((entry) => ({ entry, node: n.id })),
  );
  const stateSafe = committedEntries.every(({ entry }) =>
    committedEntries.every(
      (other) =>
        other.entry.index !== entry.index ||
        (other.entry.term === entry.term && other.entry.command === entry.command),
    ),
  );
  const committedCanonical = new Map<number, { term: number; command: string }>();
  for (const node of cluster.nodes)
    for (const entry of node.log)
      if (entry.index <= node.commitIndex)
        committedCanonical.set(entry.index, { term: entry.term, command: entry.command });
  const leaderComplete = [...committedCanonical].every(([index, committed]) =>
    cluster.nodes
      .filter((n) => n.alive && n.role === 'leader' && n.term >= committed.term)
      .every(
        (leader) =>
          index <= leader.snapshot.index ||
          leader.log.some(
            (entry) =>
              entry.index === index &&
              entry.term === committed.term &&
              entry.command === committed.command,
          ),
      ),
  );
  return [
    {
      name: 'Election Safety',
      passed: election,
      detail: election ? 'At most one leader per term.' : 'Multiple leaders share a term.',
    },
    {
      name: 'Log Matching',
      passed: matching,
      detail: matching ? 'Shared prefixes agree.' : 'Conflicting log prefixes found.',
    },
    {
      name: 'Leader Completeness',
      passed: leaderComplete,
      detail: leaderComplete
        ? 'Committed entries survive leadership changes.'
        : 'A leader is missing a committed entry.',
    },
    {
      name: 'State Machine Safety',
      passed: stateSafe,
      detail: stateSafe
        ? 'No index is committed with conflicting commands.'
        : 'Conflicting committed commands found.',
    },
  ];
}
