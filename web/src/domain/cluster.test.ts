import { expect, test } from "bun:test";
import {
  applyMessages,
  conditionOf,
  emptyCluster,
  isStaleLeader,
  leaderOf,
  quorumOf,
  type NodeStatus,
} from "./cluster";

const members = ["a", "b", "c"].map((id) => ({ id, address: id, voter: true }));
const status = (id: string, over: Partial<NodeStatus> = {}) => ({
  kind: "status" as const,
  status: {
    id, role: "follower", term: 1, votedFor: "", leaderId: "", commitIndex: 0,
    lastLogIndex: 0, electionTimeoutMs: 0, electionRemainingMs: 0, votes: [],
    logTail: [], stopped: false, isolated: false, members, ...over,
  } satisfies NodeStatus,
});

test("分断で残った古い Leader を本物と区別する", () => {
  const s = applyMessages(emptyCluster, [
    status("a", { role: "leader", term: 1, isolated: true }),
    status("b", { role: "leader", term: 2 }),
    status("c", { term: 2 }),
  ], 0);
  expect(leaderOf(s)?.id).toBe("b");
  expect(isStaleLeader(s, "a")).toBe(true);
  expect(quorumOf(s)).toEqual({ voters: 3, needed: 2, healthy: 2 });
});

test("状態が変わったときだけ履歴を区切る", () => {
  let s = applyMessages(emptyCluster, [status("a")], 0);
  s = applyMessages(s, [status("a")], 10);
  s = applyMessages(s, [{ kind: "unreachable", nodeId: "a" }], 20);
  expect(conditionOf(s, "a")).toBe("unreachable");
  expect(s.history.a?.map((x) => [x.condition, x.from, x.to])).toEqual([
    ["follower", 0, 20],
    ["unreachable", 20, null],
  ]);
  s = applyMessages(s, [{ kind: "forgotten", nodeId: "a" }], 30);
  expect(s.nodes).toEqual({});
});
