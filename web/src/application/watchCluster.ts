import {
  latestMembers,
  type FeedMessage,
  type NodeStatus,
} from "@/domain/cluster";
import type { NodeDirectory, NodeRef, RaftGateway } from "./ports";

const RECONNECT_MS = 1_000;
/** 状態は常に流れ続けるので、これだけ途絶えたら接続は死んでいる。 */
const SILENCE_MS = 3_000;

/**
 * 全ノードの観測を 1 本にまとめる。signal が中断されるまで続く。
 * 構成の変化に合わせて、監視するノードを自動で増減する。
 */
export function watchCluster(
  gateway: RaftGateway,
  directory: NodeDirectory,
  emit: (message: FeedMessage) => void,
  signal: AbortSignal,
): void {
  const watchers = new Map<string, AbortController>();
  const latest = new Map<string, NodeStatus>();
  const down = new Set<string>();

  const follow = () => {
    const members = latestMembers([...latest.values()]);
    if (members.length === 0) return;
    for (const m of members) start(m);
    for (const id of [...down]) {
      if (members.some((m) => m.id === id)) continue;
      watchers.get(id)?.abort();
      watchers.delete(id);
      down.delete(id);
      emit({ kind: "forgotten", nodeId: id });
    }
  };

  const start = (node: NodeRef) => {
    if (watchers.has(node.id) || signal.aborted) return;
    const controller = new AbortController();
    watchers.set(node.id, controller);
    void run(node, AbortSignal.any([signal, controller.signal]));
  };

  const run = async (node: NodeRef, stop: AbortSignal) => {
    while (!stop.aborted) {
      const attempt = new AbortController();
      let silence = setTimeout(() => attempt.abort(), SILENCE_MS);
      try {
        const stream = gateway.watch(
          node.address,
          AbortSignal.any([stop, attempt.signal]),
        );
        for await (const m of stream) {
          if (stop.aborted) return;
          clearTimeout(silence);
          silence = setTimeout(() => attempt.abort(), SILENCE_MS);
          emit(m);
          if (m.kind === "status") {
            down.delete(node.id);
            latest.set(node.id, m.status);
            follow();
          }
        }
      } catch {
        // 到達不能として下で扱い、つなぎ直す。
      } finally {
        clearTimeout(silence);
      }
      if (stop.aborted) return;
      latest.delete(node.id);
      down.add(node.id);
      emit({ kind: "unreachable", nodeId: node.id });
      follow();
      await new Promise((r) => setTimeout(r, RECONNECT_MS));
    }
  };

  for (const seed of directory.seeds) start(seed);
}
