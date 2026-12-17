import { atom } from "jotai";
import type { ClusterCommands, ClusterFeed } from "@/application/ports";

export interface Ports {
  feed: ClusterFeed;
  commands: ClusterCommands;
}

/** 依存の注入口。具体的な実装は app/providers.tsx が Store に入れる。 */
export const portsAtom = atom<Ports>({
  feed: { subscribe: () => () => {} },
  get commands(): never {
    throw new Error("portsAtom が初期化されていません");
  },
});
