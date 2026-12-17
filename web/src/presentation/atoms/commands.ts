import { atom, type Setter } from "jotai";
import type { ClusterCommands, Fault } from "@/application/ports";
import { portsAtom } from "./ports";

export interface Notice {
  kind: "success" | "error";
  text: string;
}

export const noticeAtom = atom<Notice | null>(null);

/** 実行中の操作。増減は数十秒かかりうるので、KV や障害注入とは別に扱う。 */
export const scalingAtom = atom<"add" | "remove" | null>(null);

async function report(set: Setter, run: () => Promise<string | null>) {
  try {
    const text = await run();
    set(noticeAtom, text === null ? null : { kind: "success", text });
  } catch (e) {
    set(noticeAtom, {
      kind: "error",
      text: e instanceof Error ? e.message : String(e),
    });
  }
}

export type KvRequest =
  | { op: "put"; key: string; value: string }
  | { op: "get" | "delete"; key: string };

export const kvAtom = atom(null, (get, set, req: KvRequest) =>
  report(set, () => runKv(get(portsAtom).commands, req)),
);

async function runKv(commands: ClusterCommands, req: KvRequest) {
  switch (req.op) {
    case "put": {
      const { index } = await commands.put(req.key, req.value);
      return `${req.key} を書き込みました（index ${index}）`;
    }
    case "delete": {
      const { index } = await commands.delete(req.key);
      return `${req.key} を削除しました（index ${index}）`;
    }
    case "get": {
      const { found, value } = await commands.get(req.key);
      return found ? `${req.key} = ${value}` : `${req.key} は存在しません`;
    }
  }
}

export const setFaultAtom = atom(
  null,
  (get, set, req: { nodeId: string; fault: Fault }) =>
    report(set, async () => {
      await get(portsAtom).commands.setFault(req.nodeId, req.fault);
      return null;
    }),
);

export const scaleAtom = atom(
  null,
  async (get, set, direction: "add" | "remove") => {
    if (get(scalingAtom)) return;
    set(scalingAtom, direction);
    set(noticeAtom, null);
    const { commands } = get(portsAtom);
    await report(set, async () =>
      direction === "add"
        ? `${(await commands.addNode()).id} を追加しました。ログが追いつくと投票に加わります`
        : `${(await commands.removeNode()).id} を外しました`,
    );
    set(scalingAtom, null);
  },
);
