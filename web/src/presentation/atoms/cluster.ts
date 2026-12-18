import { atom } from "jotai";
import {
  applyMessages,
  compareNodeIds,
  conditionOf,
  emptyCluster,
  isStaleLeader,
  leaderOf,
  linksOf,
  membersOf,
  quorumOf,
  type ClusterState,
  type FeedMessage,
} from "@/domain/cluster";
import { portsAtom } from "./ports";

const FLUSH_MS = 100;
const CLOCK_MS = 250;

const clusterAtom = atom<ClusterState>(emptyCluster);
const connectedValueAtom = atom(false);

/**
 * ブラウザとサーバーの接続状態。
 * このアトムが使われている間だけ購読し、届いた分を FLUSH_MS ごとにまとめて反映する。
 */
export const connectedAtom = atom(
  (get) => get(connectedValueAtom),
  (get, set) => {
    let buffer: FeedMessage[] = [];
    const unsubscribe = get(portsAtom).feed.subscribe({
      onMessage: (m) => buffer.push(m),
      onConnectionChange: (c) => set(connectedValueAtom, c),
    });
    const timer = setInterval(() => {
      const messages = buffer;
      buffer = [];
      // 空でも反映し、表示期限の過ぎた通信や履歴を片付ける。
      set(clusterAtom, (s) => applyMessages(s, messages, Date.now()));
    }, FLUSH_MS);
    return () => {
      clearInterval(timer);
      unsubscribe();
    };
  },
);
connectedAtom.onMount = (connect) => connect();

/** 時間軸の描画に使う現在時刻。 */
export const clockAtom = atom(0);
clockAtom.onMount = (set) => {
  set(Date.now());
  const timer = setInterval(() => set(Date.now()), CLOCK_MS);
  return () => clearInterval(timer);
};

export const nodesAtom = atom((get) => {
  const state = get(clusterAtom);
  return Object.values(state.nodes)
    .sort((a, b) => compareNodeIds(a.id, b.id))
    .map((node) => ({
      ...node,
      condition: conditionOf(state, node.id),
      stale: isStaleLeader(state, node.id),
    }));
});
export type NodeView = ReturnType<(typeof nodesAtom)["read"]>[number];

export const leaderAtom = atom((get) => leaderOf(get(clusterAtom)));
export const quorumAtom = atom((get) => quorumOf(get(clusterAtom)));
export const memberCountAtom = atom((get) => membersOf(get(clusterAtom)).length);
export const linksAtom = atom((get) => linksOf(get(clusterAtom)));
export const packetsAtom = atom((get) => get(clusterAtom).packets);
export const eventsAtom = atom((get) => get(clusterAtom).events);
export const historyAtom = atom((get) => get(clusterAtom).history);
