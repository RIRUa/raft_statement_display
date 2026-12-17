import { ClusterService } from "@/application/clusterService";
import type { NodeDirectory, RaftGateway } from "@/application/ports";
import { ConnectRaftGateway } from "./connectRaftGateway";
import { KubernetesProvisioner, LocalProvisioner } from "./provisioners";

interface Container {
  gateway: RaftGateway;
  directory: NodeDirectory;
  service: ClusterService;
}

// Next.js は route ごとにモジュールを複製しうるため、排他制御の状態を globalThis で共有する。
const shared = globalThis as { raftContainer?: Container };

/** サーバー側の依存の組み立て。ビルド時に環境変数を要求しないよう、初回利用時に作る。 */
export function container(): Container {
  return (shared.raftContainer ??= build());
}

function build(): Container {
  const template = required("RAFT_NODE_ADDRESS"); // 例: http://raft-{n}.raft-headless:8080
  const at = (n: number) => ({
    id: `raft-${n}`,
    address: template.replace("{n}", String(n)),
  });
  const directory: NodeDirectory = {
    seeds: Array.from({ length: positive("RAFT_SEED_COUNT", 5) }, (_, n) =>
      at(n),
    ),
    maxNodes: positive("RAFT_MAX_NODES", 9),
    at,
  };
  const supervisor = process.env.RAFT_SUPERVISOR_URL;
  const provisioner = supervisor
    ? new LocalProvisioner(supervisor)
    : new KubernetesProvisioner(required("RAFT_STATEFULSET"));
  const gateway = new ConnectRaftGateway();
  return {
    gateway,
    directory,
    service: new ClusterService(gateway, provisioner, directory),
  };
}

function required(name: string): string {
  const v = process.env[name];
  if (!v) throw new Error(`環境変数 ${name} が必要です`);
  return v;
}

function positive(name: string, fallback: number): number {
  const n = Number(process.env[name] ?? fallback);
  if (!Number.isInteger(n) || n < 1) {
    throw new Error(`環境変数 ${name} は正の整数でなければなりません`);
  }
  return n;
}
