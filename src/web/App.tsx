type IconName = 'activity' | 'moon' | 'play' | 'plus' | 'sun' | 'wifi' | 'wifiOff';
function Icon({
  name,
  size = 16,
}: {
  readonly name: IconName;
  readonly size?: number;
}): React.JSX.Element {
  const common = {
    width: size,
    height: size,
    viewBox: '0 0 24 24',
    fill: 'none',
    stroke: 'currentColor',
    strokeWidth: 2,
    strokeLinecap: 'round' as const,
    strokeLinejoin: 'round' as const,
    'aria-hidden': true as const,
  };
  switch (name) {
    case 'activity':
      return (
        <svg {...common}>
          <path d="M22 12h-4l-3 9L9 3l-3 9H2" />
        </svg>
      );
    case 'moon':
      return (
        <svg {...common}>
          <path d="M20.9 13A9 9 0 0 1 11 3.1 9 9 0 1 0 20.9 13Z" />
        </svg>
      );
    case 'play':
      return (
        <svg {...common}>
          <path d="m7 4 13 8-13 8z" />
        </svg>
      );
    case 'plus':
      return (
        <svg {...common}>
          <path d="M12 5v14M5 12h14" />
        </svg>
      );
    case 'sun':
      return (
        <svg {...common}>
          <circle cx="12" cy="12" r="4" />
          <path d="M12 2v2m0 16v2M4.93 4.93l1.42 1.42m11.3 11.3 1.42 1.42M2 12h2m16 0h2M4.93 19.07l1.42-1.42m11.3-11.3 1.42-1.42" />
        </svg>
      );
    case 'wifi':
      return (
        <svg {...common}>
          <path d="M5 12.55a11 11 0 0 1 14.08 0M1.42 9a16 16 0 0 1 21.16 0M8.53 16.11a6 6 0 0 1 6.95 0M12 20h.01" />
        </svg>
      );
    case 'wifiOff':
      return (
        <svg {...common}>
          <path d="m2 2 20 20M8.5 8.5a6 6 0 0 1 7 7M5 12.55a11 11 0 0 1 3-1.9m7-2a11 11 0 0 1 4 2.2M1.42 9a16 16 0 0 1 2.2-1.75M8.53 16.11a6 6 0 0 1 2.4-1.08M12 20h.01" />
        </svg>
      );
  }
}
import { useEffect, useMemo, useState } from 'react';
import {
  SCENARIO_PRESETS,
  activeLeader,
  addNode,
  compactSnapshot,
  createCluster,
  createScenarioPreset,
  crashNode,
  propose,
  readIndex,
  removeNode,
  restartNode,
  tick,
  type ScenarioPreset,
} from '../core/raft';
import { createNetwork, networkStep, partition } from '../core/network';
import { verifyInvariants } from '../core/verifier';
import type { RaftCluster } from '../core/raft';
import type { Network } from '../core/network';

export default function App(): React.JSX.Element {
  const [cluster, setCluster] = useState<RaftCluster>(() => createCluster(5));
  const [preset, setPreset] = useState<ScenarioPreset>('Split-Brain Partition');
  const [network, setNetwork] = useState<Network>(() =>
    createNetwork(42, { minLatency: 1, maxLatency: 3, dropRate: 0.04, reorder: true }),
  );
  const [groups, setGroups] = useState<readonly (readonly number[])[]>([[0, 1, 2, 3, 4]]);
  const [revision, setRevision] = useState(0);
  const [running, setRunning] = useState(false);
  const [command, setCommand] = useState('set x = 42');
  const [light, setLight] = useState(false);
  const [events, setEvents] = useState<string[]>(['Cluster initialized · 5 nodes online']);
  const connected = useMemo(() => partition(network, groups), [network, groups, revision]);
  useEffect(() => {
    if (!running) return;
    const timer = window.setInterval(() => {
      tick(cluster);
      networkStep(network, cluster, connected);
      setRevision((x) => x + 1);
    }, 180);
    return () => window.clearInterval(timer);
  }, [running, cluster, network, connected]);
  const step = (): void => {
    tick(cluster);
    networkStep(network, cluster, connected);
    setRevision((x) => x + 1);
  };
  const leader = activeLeader(cluster);
  const invariants = verifyInvariants(cluster);
  const n = cluster.nodes.length;
  const toggleNode = (id: number): void => {
    const node = cluster.nodes[id];
    if (node.alive) crashNode(cluster, id);
    else restartNode(cluster, id);
    setEvents((items) =>
      [`Node ${id + 1} ${node.alive ? 'crashed' : 'restarted'}`, ...items].slice(0, 7),
    );
    setRevision((x) => x + 1);
  };
  const togglePartition = (): void => {
    const next =
      groups.length === 1
        ? [
            [0, 1],
            [2, 3, 4],
          ]
        : [[0, 1, 2, 3, 4]];
    setGroups(next);
    setEvents((items) =>
      [
        next.length > 1
          ? 'Network partition · 2 groups isolated'
          : 'Network healed · full mesh restored',
        ...items,
      ].slice(0, 7),
    );
  };
  const write = (): void => {
    if (!leader || !command.trim()) return;
    try {
      propose(cluster, leader.id, command.trim());
      setEvents((items) => [`Client write · ${command.trim()}`, ...items].slice(0, 7));
      setCommand('');
      setRevision((x) => x + 1);
    } catch {
      setEvents((items) => ['Write rejected · no active leader', ...items].slice(0, 7));
    }
  };
  const positions = cluster.nodes.map((_, i) => {
    const angle = -Math.PI / 2 + (i * Math.PI * 2) / n;
    return { x: 180 + Math.cos(angle) * 119, y: 143 + Math.sin(angle) * 102 };
  });
  return (
    <main className={light ? 'app light' : 'app'}>
      <header className="topbar">
        <div className="brand">
          <div className="brand-mark">
            <Icon name="activity" size={20} />
          </div>
          <div>
            <strong>
              DistRaft<span>·</span>Lab
            </strong>
            <small>CONSENSUS PLAYGROUND</small>
          </div>
        </div>
        <div className="top-actions">
          <span className="live">
            <i /> LIVE SIMULATION
          </span>
          <button
            className="icon-btn"
            aria-label="Toggle color theme"
            onClick={() => setLight(!light)}
          >
            {light ? <Icon name="moon" size={17} /> : <Icon name="sun" size={17} />}
          </button>
        </div>
      </header>
      <section className="hero">
        <div>
          <div className="eyebrow">DISTRIBUTED SYSTEMS / 01</div>
          <h1>
            Consensus, <em>under pressure.</em>
          </h1>
          <p>Explore Raft elections, replication, and failure recovery in a living cluster.</p>
        </div>
        <div className="hero-meta">
          <span>CLUSTER STATUS</span>
          <strong className={leader ? 'healthy' : 'warning'}>
            {leader ? '● QUORUM ACTIVE' : '● ELECTING'}
          </strong>
          <span>
            TERM <b className="mono">{Math.max(...cluster.nodes.map((x) => x.term))}</b>　·　TICK{' '}
            <b className="mono">{cluster.tick}</b>
          </span>
        </div>
      </section>
      <div className="toolbar">
        <div className="controls">
          <button className="primary" onClick={() => setRunning(!running)}>
            <Icon name="play" size={15} />
            {running ? 'Pause' : 'Run simulation'}
          </button>
          <button className="secondary" onClick={step}>
            Step <span>→</span>
          </button>
          <button className="secondary" onClick={togglePartition}>
            {groups.length === 1 ? (
              <Icon name="wifiOff" size={15} />
            ) : (
              <Icon name="wifi" size={15} />
            )}{' '}
            {groups.length === 1 ? 'Partition network' : 'Heal network'}
          </button>
          <select
            aria-label="Scenario preset"
            className="secondary"
            value={preset}
            onChange={(e) => {
              const p = e.target.value as ScenarioPreset;
              setPreset(p);
              const nextCluster = createScenarioPreset(p);
              setCluster(nextCluster);
              setNetwork(createNetwork(42, { minLatency: 1, maxLatency: 3, dropRate: 0.04, reorder: true }));
              setGroups(
                p === 'Split-Brain Partition'
                  ? [
                      [0, 1],
                      [2, 3, 4],
                    ]
                  : [nextCluster.nodes.map((node) => node.id)],
              );
              setEvents((items) => [`Loaded scenario · ${p}`, ...items].slice(0, 7));
              setRevision((x) => x + 1);
            }}
          >
            {SCENARIO_PRESETS.map((p) => (
              <option key={p} value={p}>
                {p}
              </option>
            ))}
          </select>
          <button
            className="secondary"
            onClick={() => {
              const added = addNode(cluster);
              setGroups([cluster.nodes.map((node) => node.id)]);
              setEvents((items) => [`Added node N${added.id + 1}`, ...items].slice(0, 7));
              setRevision((x) => x + 1);
            }}
          >
            + Node
          </button>
          <button
            className="secondary"
            disabled={cluster.nodes.length <= 3}
            onClick={() => {
              const removedId = cluster.nodes.length - 1;
              if (removeNode(cluster, removedId)) {
                setGroups([cluster.nodes.map((node) => node.id)]);
                setEvents((items) => [`Removed node N${removedId + 1}`, ...items].slice(0, 7));
                setRevision((x) => x + 1);
              }
            }}
          >
            − Node
          </button>
          <button
            className="secondary"
            disabled={!leader || leader.commitIndex <= leader.snapshot.index}
            onClick={() => {
              if (!leader) return;
              try {
                compactSnapshot(leader, leader.commitIndex);
                setEvents((items) =>
                  [`Snapshot compacted @ idx ${leader.snapshot.index} (T${leader.snapshot.term})`, ...items].slice(0, 7),
                );
                setRevision((x) => x + 1);
              } catch (err) {
                setEvents((items) => [`Snapshot skipped · ${(err as Error).message}`, ...items].slice(0, 7));
              }
            }}
          >
            Snapshot
          </button>
          <button
            className="secondary"
            disabled={!leader}
            onClick={() => {
              if (!leader) return;
              try {
                const idx = readIndex(cluster, leader.id);
                setEvents((items) => [`ReadIndex verified @ ${idx} (quorum ok)`, ...items].slice(0, 7));
              } catch (err) {
                setEvents((items) => [`ReadIndex rejected · ${(err as Error).message}`, ...items].slice(0, 7));
              }
            }}
          >
            ReadIndex
          </button>
        </div>
        <div className="control-note">
          <span className="signal" /> 4% packet loss <span className="divider" /> 1–3 tick latency{' '}
          <span className="divider" /> {cluster.outbound.length} RPCs queued
        </div>
      </div>
      <div className="layout">
        <section className="panel topology">
          <div className="panel-head">
            <div>
              <div className="section-label">01 / NETWORK TOPOLOGY</div>
              <h2>
                Cluster map <span className="count">{n} nodes</span>
              </h2>
            </div>
            <span className="round-status">
              <i /> {groups.length === 1 ? 'CONNECTED' : 'PARTITIONED'}
            </span>
          </div>
          <div className="diagram">
            <svg viewBox="0 0 360 286" role="img" aria-label="Raft cluster network topology">
              <title>Five node Raft topology and active RPC links</title>
              <defs>
                <pattern id="grid" width="18" height="18" patternUnits="userSpaceOnUse">
                  <path
                    d="M 18 0 L 0 0 0 18"
                    fill="none"
                    stroke="var(--border)"
                    strokeWidth=".55"
                    opacity=".45"
                  />
                </pattern>
              </defs>
              <rect width="360" height="286" fill="url(#grid)" />
              {cluster.nodes.flatMap((a) =>
                cluster.nodes
                  .filter((b) => b.id > a.id && connected(a.id, b.id))
                  .map((b) => (
                    <line
                      key={`${a.id}-${b.id}`}
                      x1={positions[a.id]?.x}
                      y1={positions[a.id]?.y}
                      x2={positions[b.id]?.x}
                      y2={positions[b.id]?.y}
                      stroke={a.role === 'leader' ? '#7b62de' : 'var(--border)'}
                      strokeWidth={a.role === 'leader' ? 1.7 : 1}
                    />
                  )),
              )}
              {cluster.nodes.map((node, i) => {
                const p = positions[i];
                return (
                  <g
                    key={node.id}
                    onClick={() => toggleNode(node.id)}
                    style={{ cursor: 'pointer' }}
                  >
                    <circle
                      cx={p?.x}
                      cy={p?.y}
                      r="29"
                      fill="var(--surface)"
                      stroke={
                        node.role === 'leader'
                          ? '#a38cff'
                          : node.alive
                            ? 'var(--border)'
                            : '#e56d79'
                      }
                      strokeWidth={node.role === 'leader' ? 2 : 1.3}
                    />
                    {node.role === 'leader' && (
                      <circle
                        cx={p?.x}
                        cy={p?.y}
                        r="35"
                        fill="none"
                        stroke="#9d83ff"
                        strokeDasharray="3 4"
                        opacity=".6"
                      />
                    )}
                    <text
                      x={p?.x}
                      y={(p?.y ?? 0) - 1}
                      textAnchor="middle"
                      fill="var(--text)"
                      fontSize="11"
                      fontWeight="700"
                    >
                      N{node.id + 1}
                    </text>
                    <text
                      x={p?.x}
                      y={(p?.y ?? 0) + 12}
                      textAnchor="middle"
                      fill={node.alive ? 'var(--muted)' : '#e56d79'}
                      fontSize="7"
                    >
                      {node.role.toUpperCase()}
                    </text>
                  </g>
                );
              })}
              {cluster.outbound.slice(-9).map((rpc, index) => {
                const a = positions[rpc.from];
                const b = positions[rpc.to];
                return a && b ? (
                  <circle key={`${index}-${rpc.kind}`} r="3" fill="#55d9bd">
                    <animateMotion
                      dur="1s"
                      repeatCount="indefinite"
                      path={`M ${a.x} ${a.y} L ${b.x} ${b.y}`}
                    />
                  </circle>
                ) : null;
              })}
            </svg>
          </div>
          <div className="node-strip">
            {cluster.nodes.map((node) => (
              <button className="node-row" key={node.id} onClick={() => toggleNode(node.id)}>
                <span className={`node-dot ${node.role}`} />
                <b>N{node.id + 1}</b>
                <span className="node-role">{node.role}</span>
                <span className="mono node-term">
                  T{node.term}
                  {node.snapshot.index > 0 ? ` · S${node.snapshot.index}` : ''}
                </span>
                <span className="log-mini">
                  {node.log.slice(-8).map((entry) => (
                    <i key={entry.index} title={`index ${entry.index}, term ${entry.term}`} />
                  ))}
                </span>
              </button>
            ))}
          </div>
          {cluster.outbound.length > 0 && (
            <div style={{ marginTop: 10, padding: '8px 12px', fontSize: 11, opacity: 0.85, fontFamily: 'monospace' }}>
              <strong>Recent RPCs:</strong>{' '}
              {cluster.outbound
                .slice(-6)
                .map((rpc) => `${rpc.kind} N${rpc.from + 1}→N${rpc.to + 1}(T${rpc.term})`)
                .join(' · ')}
            </div>
          )}
        </section>
        <div className="right-column">
          <section className="panel invariants">
            <div className="panel-head compact">
              <div>
                <div className="section-label">02 / SAFETY CHECKS</div>
                <h2>
                  Invariants{' '}
                  <span className="count">
                    {invariants.filter((x) => x.passed).length}/{invariants.length} passing
                  </span>
                </h2>
              </div>
            </div>
            {invariants.map((item) => (
              <div className="invariant" key={item.name}>
                <span className={item.passed ? 'check pass' : 'check fail'}>
                  {item.passed ? '✓' : '!'}
                </span>
                <div>
                  <strong>{item.name}</strong>
                  <small>{item.detail}</small>
                </div>
                <span className={item.passed ? 'badge-pass' : 'badge-fail'}>
                  {item.passed ? 'PASS' : 'FAIL'}
                </span>
              </div>
            ))}
          </section>
          <section className="panel console">
            <div className="panel-head compact">
              <div>
                <div className="section-label">03 / CLIENT OPERATIONS</div>
                <h2>Write console</h2>
              </div>
              <span className="count">{leader ? `leader N${leader.id + 1}` : 'no leader'}</span>
            </div>
            <div className="write-line">
              <span className="prompt">$</span>
              <input
                aria-label="Client command"
                value={command}
                onChange={(event) => setCommand(event.target.value)}
                onKeyDown={(event) => {
                  if (event.key === 'Enter') write();
                }}
                placeholder="command to replicate"
              />
              <button onClick={write} disabled={!leader}>
                <Icon name="plus" size={16} />
              </button>
            </div>
            <div className="event-feed">
              {events.slice(0, 4).map((event, i) => (
                <div key={`${event}-${i}`}>
                  <span className="feed-dot" />
                  <span>{event}</span>
                  <time>{i === 0 ? 'now' : `${i + 1}s`}</time>
                </div>
              ))}
            </div>
          </section>
        </div>
      </div>
      <footer>
        <span>
          DistRaft-Lab <span className="footer-dot">·</span> deterministic consensus playground
        </span>
        <span className="mono">
          COMMIT INDEX <b>{Math.max(...cluster.nodes.map((x) => x.commitIndex))}</b>
        </span>
      </footer>
    </main>
  );
}
