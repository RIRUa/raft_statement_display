import type { FeedMessage, NodeStatus, RaftEvent } from "@/domain/cluster";

// --- サーバー側のポート ---

export interface NodeRef {
  id: string;
  address: string;
}

/** Raft ノードとの通信。失敗は AppError で投げる。 */
export interface RaftGateway {
  status(address: string): Promise<NodeStatus>;
  watch(
    address: string,
    signal: AbortSignal,
  ): AsyncIterable<
    | { kind: "status"; status: NodeStatus }
    | { kind: "event"; event: RaftEvent }
  >;
  setFault(address: string, fault: Fault): Promise<void>;
  addMember(leader: string, node: NodeRef): Promise<void>;
  removeMember(leader: string, id: string): Promise<void>;
  put(leader: string, key: string, value: string): Promise<{ index: number }>;
  delete(leader: string, key: string): Promise<{ index: number }>;
  get(leader: string, key: string): Promise<{ found: boolean; value: string }>;
}

/** ノードのプロセス（Pod）を増減させる。番号は 0 から連続する。 */
export interface NodeProvisioner {
  count(): Promise<number>;
  /** 現在 from 台であることを条件に to 台へ変える。食い違えば conflict。 */
  scale(from: number, to: number): Promise<void>;
}

/** ノード番号から ID と接続先を決める規則。 */
export interface NodeDirectory {
  /** クラスタを最初に作ったノード。観測の起点にする。 */
  seeds: readonly NodeRef[];
  maxNodes: number;
  at(ordinal: number): NodeRef;
}

// --- ブラウザ側のポート ---

export interface Fault {
  stopped: boolean;
  isolated: boolean;
}

export interface ClusterFeed {
  subscribe(listener: {
    onMessage(message: FeedMessage): void;
    onConnectionChange(connected: boolean): void;
  }): () => void;
}

/** 失敗は、利用者に見せられるメッセージを持つ Error で投げる。 */
export interface ClusterCommands {
  put(key: string, value: string): Promise<{ index: number }>;
  delete(key: string): Promise<{ index: number }>;
  get(key: string): Promise<{ found: boolean; value: string }>;
  setFault(nodeId: string, fault: Fault): Promise<void>;
  addNode(): Promise<{ id: string }>;
  removeNode(): Promise<{ id: string }>;
}
