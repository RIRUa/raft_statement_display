// クラスタを観測した結果のモデル。React も通信も知らない純粋なコード。

export type Role = "follower" | "candidate" | "leader";

export interface Member {
  id: string;
  address: string;
  /** false なら Learner（複製は受けるが投票しない）。 */
  voter: boolean;
}

export interface LogEntry {
  index: number;
  term: number;
  description: string;
}

export interface NodeStatus {
  id: string;
  role: Role;
  term: number;
  votedFor: string;
  leaderId: string;
  commitIndex: number;
  lastLogIndex: number;
  electionTimeoutMs: number;
  electionRemainingMs: number;
  votes: string[];
  logTail: LogEntry[];
  stopped: boolean;
  isolated: boolean;
  members: Member[];
}

export type EventType =
  | "electionStarted"
  | "voteGranted"
  | "voteDenied"
  | "voteReceived"
  | "becameLeader"
  | "steppedDown"
  | "committed"
  | "logTruncated"
  | "faultChanged"
  | "requestVoteSent"
  | "appendEntriesSent"
  | "rpcDropped"
  | "memberAdded"
  | "memberPromoted"
  | "memberRemoved";

export interface RaftEvent {
  seq: number;
  timeMs: number;
  nodeId: string;
  term: number;
  type: EventType;
  peerId: string;
  index: number;
  entryCount: number;
}

/** 観測の流れに乗るメッセージ。 */
export type FeedMessage =
  | { kind: "status"; status: NodeStatus }
  | { kind: "event"; event: RaftEvent }
  | { kind: "unreachable"; nodeId: string }
  /** クラスタから外れて停止したので、表示から消してよい。 */
  | { kind: "forgotten"; nodeId: string };

/** 画面上の状態。Raft の役割に、到達不能や Learner などの観測上の区別を加えたもの。 */
export type NodeCondition =
  | Role
  | "learner"
  | "outsider"
  | "stopped"
  | "unreachable";

export interface ObservedNode {
  id: string;
  /** 一度も状態を受け取っていなければ null。 */
  status: NodeStatus | null;
  reachable: boolean;
  receivedAt: number;
}

export interface Span {
  condition: NodeCondition;
  term: number;
  from: number;
  /** null なら継続中。 */
  to: number | null;
}

export type PacketKind = "vote" | "ballot" | "heartbeat" | "entries";

export interface Packet {
  id: string;
  from: string;
  to: string;
  kind: PacketKind;
  dropped: boolean;
  at: number;
}

export interface ClusterState {
  nodes: Record<string, ObservedNode>;
  /** 新しい順。 */
  events: RaftEvent[];
  packets: Packet[];
  history: Record<string, Span[]>;
}

export const HISTORY_MS = 60_000;
export const PACKET_MS = 700;
const MAX_EVENTS = 200;

export const emptyCluster: ClusterState = {
  nodes: {},
  events: [],
  packets: [],
  history: {},
};

/** 受け取ったメッセージをまとめて反映する。 */
export function applyMessages(
  state: ClusterState,
  messages: readonly FeedMessage[],
  now: number,
): ClusterState {
  const nodes = { ...state.nodes };
  const events = [...state.events];
  const packets = state.packets.filter((p) => now - p.at < PACKET_MS);

  for (const m of messages) {
    switch (m.kind) {
      case "status":
        nodes[m.status.id] = {
          id: m.status.id,
          status: m.status,
          reachable: true,
          receivedAt: now,
        };
        break;
      case "unreachable":
        nodes[m.nodeId] = {
          id: m.nodeId,
          status: nodes[m.nodeId]?.status ?? null,
          reachable: false,
          receivedAt: now,
        };
        break;
      case "forgotten":
        delete nodes[m.nodeId];
        break;
      case "event": {
        const packet = toPacket(m.event, now);
        if (packet) packets.push(packet);
        if (!isTraffic(m.event.type)) events.unshift(m.event);
        break;
      }
    }
  }
  const next: ClusterState = {
    nodes,
    events: events.slice(0, MAX_EVENTS),
    packets,
    history: {},
  };
  for (const id of Object.keys(nodes)) {
    next.history[id] = extendHistory(
      state.history[id] ?? [],
      conditionOf(next, id),
      nodes[id]?.status?.term ?? 0,
      now,
    );
  }
  return next;
}

function isTraffic(type: EventType): boolean {
  return (
    type === "requestVoteSent" ||
    type === "appendEntriesSent" ||
    type === "rpcDropped"
  );
}

function toPacket(e: RaftEvent, now: number): Packet | null {
  const base = {
    id: `${e.nodeId}-${e.timeMs}-${e.seq}`,
    from: e.nodeId,
    to: e.peerId,
    dropped: false,
    at: now,
  };
  switch (e.type) {
    case "requestVoteSent":
      return { ...base, kind: "vote" };
    case "voteGranted":
      return { ...base, kind: "ballot" };
    case "appendEntriesSent":
      return { ...base, kind: e.entryCount > 0 ? "entries" : "heartbeat" };
    case "rpcDropped":
      return { ...base, kind: "heartbeat", dropped: true };
    default:
      return null;
  }
}

function extendHistory(
  spans: Span[],
  condition: NodeCondition,
  term: number,
  now: number,
): Span[] {
  const kept = spans.filter((s) => s.to === null || now - s.to < HISTORY_MS);
  const last = kept.at(-1);
  if (last && last.condition === condition && last.term === term) return kept;
  return [
    ...kept.map((s) => (s.to === null ? { ...s, to: now } : s)),
    { condition, term, from: now, to: null },
  ];
}

/** 本物の Leader。分断で取り残された古い Leader は term が小さいので選ばれない。 */
export function leaderOf(state: ClusterState): NodeStatus | null {
  return pickLeader(
    Object.values(state.nodes).flatMap((n) =>
      n.reachable && n.status ? [n.status] : [],
    ),
  );
}

export function pickLeader(statuses: readonly NodeStatus[]): NodeStatus | null {
  return statuses
    .filter((s) => s.role === "leader" && !s.stopped)
    .reduce<NodeStatus | null>(
      (best, s) => (best === null || s.term > best.term ? s : best),
      null,
    );
}

/** 最も信頼できる構成。Leader がいなければ、最も進んだノードの認識を使う。 */
export function latestMembers(statuses: readonly NodeStatus[]): Member[] {
  const leader = pickLeader(statuses);
  if (leader) return leader.members;
  return statuses.reduce<NodeStatus | null>(
    (best, s) =>
      best === null || s.commitIndex > best.commitIndex ? s : best,
    null,
  )?.members ?? [];
}

export function membersOf(state: ClusterState): Member[] {
  return latestMembers(
    Object.values(state.nodes).flatMap((n) => (n.status ? [n.status] : [])),
  );
}

export function conditionOf(state: ClusterState, id: string): NodeCondition {
  const node = state.nodes[id];
  if (!node?.status || !node.reachable) return "unreachable";
  if (node.status.stopped) return "stopped";
  if (node.status.role !== "follower") return node.status.role;
  const member = membersOf(state).find((m) => m.id === id);
  if (!member) return "outsider";
  return member.voter ? "follower" : "learner";
}

export function isStaleLeader(state: ClusterState, id: string): boolean {
  const leader = leaderOf(state);
  return (
    conditionOf(state, id) === "leader" && leader !== null && leader.id !== id
  );
}

/**
 * 実際に通信する組。Leader は全メンバーへ、Candidate は投票メンバーへ送る。
 * Follower 同士は通信しないので含まない。
 */
export function linksOf(state: ClusterState): [string, string][] {
  const links = new Map<string, [string, string]>();
  for (const { id, status } of Object.values(state.nodes)) {
    if (!status || status.role === "follower" || !canTalk(state, id)) continue;
    for (const m of status.members) {
      if (m.id === id || !canTalk(state, m.id)) continue;
      if (status.role === "candidate" && !m.voter) continue;
      // 互いに送り合う組も 1 本にまとめる。
      const pair: [string, string] = id < m.id ? [id, m.id] : [m.id, id];
      links.set(pair.join("/"), pair);
    }
  }
  return [...links.values()];
}

/** 到達でき、停止も分断もしていない。 */
function canTalk(state: ClusterState, id: string): boolean {
  const n = state.nodes[id];
  return !!n?.reachable && !!n.status && !n.status.stopped && !n.status.isolated;
}

export interface Quorum {
  voters: number;
  needed: number;
  /** 到達でき、停止も分断もしていない投票メンバー数。 */
  healthy: number;
}

export function quorumOf(state: ClusterState): Quorum {
  const voters = membersOf(state).filter((m) => m.voter);
  const healthy = voters.filter((m) => canTalk(state, m.id)).length;
  return {
    voters: voters.length,
    needed: Math.floor(voters.length / 2) + 1,
    healthy,
  };
}

/** raft-2 が raft-10 より前に来る順序。 */
export function compareNodeIds(a: string, b: string): number {
  return a.localeCompare(b, "en", { numeric: true });
}
