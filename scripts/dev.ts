// K8s なしで Raft クラスタと Next.js を起動する開発用スーパーバイザー。
// StatefulSet の代わりに、Web からの要求でノードのプロセスを増減させる。
import { mkdir, rm } from "node:fs/promises";
import type { Subprocess } from "bun";

const SEEDS = 5;
const BASE_PORT = 18080;
const SUPERVISOR_PORT = 18079;
const root = `${import.meta.dir}/..`;
const data = `${root}/.data`;
const binary = `${data}/raftnode`;

await mkdir(data, { recursive: true });
const build = Bun.spawnSync(["go", "build", "-o", binary, "./cmd/raftnode"], {
  cwd: `${root}/app`,
  stdio: ["ignore", "inherit", "inherit"],
});
if (!build.success) process.exit(1);

const address = (n: number) => `http://127.0.0.1:${BASE_PORT + n}`;
const peers = Array.from({ length: SEEDS }, (_, n) => `raft-${n}=${address(n)}`);
const nodes: Subprocess[] = [];

function startNode(n: number) {
  nodes[n] = Bun.spawn([binary], {
    env: {
      ...process.env,
      NODE_ID: `raft-${n}`,
      PEERS: peers.join(","),
      LISTEN_ADDR: `127.0.0.1:${BASE_PORT + n}`,
      DATA_DIR: `${data}/raft-${n}`,
      FAULT_INJECTION: "true",
    },
    stdio: ["ignore", "inherit", "inherit"],
  });
}

const replicasFile = Bun.file(`${data}/replicas`);
const initial = (await replicasFile.exists())
  ? Number(await replicasFile.text())
  : SEEDS;
for (let n = 0; n < initial; n++) startNode(n);

Bun.serve({
  hostname: "127.0.0.1",
  port: SUPERVISOR_PORT,
  async fetch(req) {
    if (req.method === "PUT") {
      const { from, to } = (await req.json()) as { from: number; to: number };
      if (from !== nodes.length) return new Response("conflict", { status: 409 });
      while (nodes.length < to) startNode(nodes.length);
      while (nodes.length > to) {
        const node = nodes.pop()!;
        node.kill();
        await node.exited;
        await rm(`${data}/raft-${nodes.length}`, { recursive: true, force: true });
      }
      await replicasFile.write(String(nodes.length));
    }
    return Response.json({ replicas: nodes.length });
  },
});

const web = Bun.spawn(["bun", "run", "dev", "--hostname", "127.0.0.1", "--port", "3100"], {
  cwd: `${root}/web`,
  env: {
    ...process.env,
    RAFT_NODE_ADDRESS: address(0).replace(/0$/, "{n}"),
    RAFT_SEED_COUNT: String(SEEDS),
    RAFT_SUPERVISOR_URL: `http://127.0.0.1:${SUPERVISOR_PORT}`,
  },
  stdio: ["ignore", "inherit", "inherit"],
});

async function shutdown() {
  web.kill();
  for (const n of nodes) n.kill();
  await Promise.all([web.exited, ...nodes.map((n) => n.exited)]);
  process.exit(0);
}
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
await web.exited;
await shutdown();
