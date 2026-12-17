import { expect, test } from "bun:test";
import type { Member, NodeStatus } from "@/domain/cluster";
import { ClusterService } from "./clusterService";
import { AppError } from "./errors";
import type { NodeRef, RaftGateway } from "./ports";

const at = (n: number): NodeRef => ({ id: `raft-${n}`, address: `a${n}` });

/** 3 台で始まり、raft-0 が Leader のクラスタ。 */
function setup(options: { failAdds?: number; replicas?: number } = {}) {
  let members: Member[] = [0, 1, 2].map((n) => ({ ...at(n), voter: true }));
  let replicas = options.replicas ?? 3;
  let failAdds = options.failAdds ?? 0;
  const calls: string[] = [];
  const gateway = {
    async status(address: string) {
      const n = Number(address.slice(1));
      if (n >= replicas) throw new AppError("unavailable", "");
      return {
        id: `raft-${n}`,
        role: n === 0 ? "leader" : "follower",
        term: 1,
        members,
      } as NodeStatus;
    },
    async addMember(leader: string, node: NodeRef) {
      calls.push(`add ${node.id} via ${leader}`);
      if (failAdds-- > 0) throw new AppError("conflict", "");
      members = [...members, { ...node, voter: false }];
    },
    async removeMember(_: string, id: string) {
      calls.push(`remove ${id}`);
      members = members.filter((m) => m.id !== id);
    },
  } as unknown as RaftGateway;
  const provisioner = {
    count: async () => replicas,
    scale: async (_: number, to: number) => {
      calls.push(`scale ${to}`);
      replicas = to;
    },
  };
  const service = new ClusterService(
    gateway,
    provisioner,
    { seeds: [0, 1, 2].map(at), maxNodes: 4, at },
    { retryMs: 1, bootMs: 100, settleMs: 100 },
  );
  return { service, calls };
}

test("起動してから参加させ、一時的な失敗は再試行する", async () => {
  const { service, calls } = setup({ failAdds: 1 });
  expect(await service.addNode()).toEqual({ id: "raft-3" });
  expect(calls).toEqual(["scale 4", "add raft-3 via a0", "add raft-3 via a0"]);
  expect(service.addNode()).rejects.toThrow("最大 4 台");
});

test("起動済みで未参加のノードがあれば、増やさずに参加させる", async () => {
  const { service, calls } = setup({ replicas: 4 });
  await service.addNode();
  expect(calls).toEqual(["add raft-3 via a0"]);
});

test("クラスタから外した後にプロセスを止める", async () => {
  const { service, calls } = setup();
  await service.removeNode();
  expect(calls).toEqual(["remove raft-2", "scale 2"]);
});

test("増減は同時に 1 つだけ受け付ける", async () => {
  const { service } = setup();
  const first = service.addNode();
  expect(service.removeNode()).rejects.toThrow("処理中");
  await first;
});
