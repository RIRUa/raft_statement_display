import {
  latestMembers,
  pickLeader,
  type Member,
  type NodeStatus,
} from "@/domain/cluster";
import { AppError, hasCode } from "./errors";
import type {
  Fault,
  NodeDirectory,
  NodeProvisioner,
  NodeRef,
  RaftGateway,
} from "./ports";

export interface Timing {
  retryMs: number;
  /** 新しいプロセスの起動を待つ上限。 */
  bootMs: number;
  /** 選挙や進行中の構成変更を待つ上限。 */
  settleMs: number;
}

const defaultTiming: Timing = {
  retryMs: 500,
  bootMs: 90_000,
  settleMs: 20_000,
};

/** クラスタへの操作。Leader の発見と再試行を引き受ける。 */
export class ClusterService {
  private scaling = false;

  constructor(
    private readonly gateway: RaftGateway,
    private readonly provisioner: NodeProvisioner,
    private readonly directory: NodeDirectory,
    private readonly timing: Timing = defaultTiming,
  ) {}

  async put(key: string, value: string) {
    return this.gateway.put((await this.leader()).address, key, value);
  }

  async delete(key: string) {
    return this.gateway.delete((await this.leader()).address, key);
  }

  async get(key: string) {
    return this.gateway.get((await this.leader()).address, key);
  }

  async setFault(nodeId: string, fault: Fault): Promise<void> {
    const { members } = await this.survey();
    const node = [...this.directory.seeds, ...members].find(
      (n) => n.id === nodeId,
    );
    if (!node) throw new AppError("notFound", `${nodeId} は存在しません`);
    await this.gateway.setFault(node.address, fault);
  }

  /**
   * プロセスを 1 つ増やし、起動を待ってからクラスタに加える。
   * 前回が途中で失敗していれば、新たに増やさずその続きから行う。
   */
  async addNode(): Promise<{ id: string }> {
    return this.exclusively(async () => {
      const { members } = await this.leader();
      const count = await this.provisioner.count();
      let node = this.directory.at(count - 1);
      if (isMember(members, node)) {
        if (count >= this.directory.maxNodes) {
          throw new AppError(
            "invalid",
            `ノードは最大 ${this.directory.maxNodes} 台です`,
          );
        }
        await this.provisioner.scale(count, count + 1);
        node = this.directory.at(count);
      }
      await this.retry(this.timing.bootMs, ["unavailable", "timeout"], () =>
        this.gateway.status(node.address),
      );
      await this.changeMembership(async (leader) => {
        try {
          await this.gateway.addMember(leader, node);
        } catch (e) {
          if (!hasCode(e, "alreadyExists")) throw e;
        }
      });
      return { id: node.id };
    });
  }

  /**
   * 番号が最大のノードをクラスタから外し、その後でプロセスを止める。
   * 逆順にすると、止めた分だけ過半数の余裕が減ってしまう。
   */
  async removeNode(): Promise<{ id: string }> {
    return this.exclusively(async () => {
      const { members } = await this.leader();
      const count = await this.provisioner.count();
      const node = this.directory.at(count - 1);
      if (isMember(members, node)) {
        await this.changeMembership(async (leader) => {
          try {
            await this.gateway.removeMember(leader, node.id);
          } catch (e) {
            if (!hasCode(e, "notFound")) throw e;
          }
        });
      }
      await this.provisioner.scale(count, count - 1);
      return { id: node.id };
    });
  }

  private async exclusively<T>(run: () => Promise<T>): Promise<T> {
    if (this.scaling) {
      throw new AppError("conflict", "別のノード増減を処理中です");
    }
    this.scaling = true;
    try {
      return await run();
    } finally {
      this.scaling = false;
    }
  }

  private changeMembership(change: (leader: string) => Promise<void>) {
    // 結果が不明な失敗の後に繰り返しても、追加済み・削除済みと分かるだけなので安全。
    return this.retry(
      this.timing.settleMs,
      ["conflict", "noLeader", "timeout", "unavailable"],
      async () => change((await this.leader()).address),
    );
  }

  private async retry<T>(
    limitMs: number,
    codes: Parameters<typeof hasCode>[1][],
    run: () => Promise<T>,
  ): Promise<T> {
    const deadline = Date.now() + limitMs;
    for (;;) {
      try {
        return await run();
      } catch (e) {
        if (!hasCode(e, ...codes) || Date.now() >= deadline) throw e;
      }
      await new Promise((r) => setTimeout(r, this.timing.retryMs));
    }
  }

  private async leader(): Promise<{ address: string; members: Member[] }> {
    const { statuses, members } = await this.survey();
    const leader = pickLeader(statuses);
    const address = members.find((m) => m.id === leader?.id)?.address;
    if (!leader || !address) {
      throw new AppError(
        "noLeader",
        "Leader がいません。選挙が終わるまで待つか、過半数のノードを復旧してください",
      );
    }
    return { address, members };
  }

  /** 起点のノードから始めて、構成に載っている全ノードの状態を集める。 */
  private async survey(): Promise<{
    statuses: NodeStatus[];
    members: Member[];
  }> {
    const seen = new Set<string>();
    const statuses: NodeStatus[] = [];
    let targets: NodeRef[] = [...this.directory.seeds];
    while (targets.length > 0) {
      for (const t of targets) seen.add(t.address);
      const results = await Promise.allSettled(
        targets.map((t) => this.gateway.status(t.address)),
      );
      const found = results.flatMap((r) =>
        r.status === "fulfilled" ? [r.value] : [],
      );
      statuses.push(...found);
      const next = new Map(
        found.flatMap((s) => s.members).map((m) => [m.address, m]),
      );
      targets = [...next.values()].filter((m) => !seen.has(m.address));
    }
    return { statuses, members: latestMembers(statuses) };
  }
}

function isMember(members: readonly Member[], node: NodeRef): boolean {
  return members.some((m) => m.id === node.id);
}
