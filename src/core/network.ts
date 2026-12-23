import { crashNode, deliverRpc, restartNode, type RaftCluster, type Rpc } from './raft';
export interface NetworkConfig {
  readonly dropRate?: number;
  readonly minLatency?: number;
  readonly maxLatency?: number;
  readonly reorder?: boolean;
}
interface Packet {
  readonly rpc: Rpc;
  readonly due: number;
}
export interface Network {
  readonly config: Required<NetworkConfig>;
  packets: Packet[];
  readonly random: () => number;
}
export function seededRandom(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
  };
}
export function createNetwork(seed = 1, config: NetworkConfig = {}): Network {
  const normalized = {
    dropRate: config.dropRate ?? 0,
    minLatency: config.minLatency ?? 1,
    maxLatency: config.maxLatency ?? 1,
    reorder: config.reorder ?? false,
  };
  if (
    !Number.isFinite(normalized.dropRate) ||
    normalized.dropRate < 0 ||
    normalized.dropRate > 1 ||
    !Number.isInteger(normalized.minLatency) ||
    !Number.isInteger(normalized.maxLatency) ||
    normalized.minLatency < 0 ||
    normalized.maxLatency < normalized.minLatency
  )
    throw new RangeError('invalid network configuration');
  return { config: normalized, packets: [], random: seededRandom(seed) };
}
export function partition(
  _network: Network,
  groups: readonly (readonly number[])[],
): (from: number, to: number) => boolean {
  const memberships = new Map<number, number>();
  groups.forEach((group, i) => group.forEach((id) => memberships.set(id, i)));
  return (from, to) =>
    memberships.has(from) && memberships.has(to) && memberships.get(from) === memberships.get(to);
}
export function networkStep(
  network: Network,
  cluster: RaftCluster,
  connected: (from: number, to: number) => boolean = () => true,
): void {
  for (const rpc of cluster.outbound.splice(0)) {
    if (!connected(rpc.from, rpc.to) || network.random() < network.config.dropRate) continue;
    const width = network.config.maxLatency - network.config.minLatency + 1;
    const delay = network.config.minLatency + Math.floor(network.random() * width);
    network.packets.push({ rpc, due: cluster.tick + delay });
  }
  if (network.config.reorder)
    for (let i = network.packets.length - 1; i > 0; i -= 1) {
      const j = Math.floor(network.random() * (i + 1));
      const current = network.packets[i];
      network.packets[i] = network.packets[j]!;
      network.packets[j] = current!;
    }
  const ready = network.packets.filter((packet) => packet.due <= cluster.tick);
  network.packets = network.packets.filter((packet) => packet.due > cluster.tick);
  for (const packet of ready)
    if (connected(packet.rpc.from, packet.rpc.to)) deliverRpc(cluster, packet.rpc);
}
export function networkCrash(cluster: RaftCluster, id: number): void {
  crashNode(cluster, id);
}
export function networkRestart(cluster: RaftCluster, id: number): void {
  restartNode(cluster, id);
}
