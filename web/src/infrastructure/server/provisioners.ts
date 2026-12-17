import { readFile } from "node:fs/promises";
import { AppError } from "@/application/errors";
import type { NodeProvisioner } from "@/application/ports";

const SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount";
const TIMEOUT_MS = 5_000;

interface Scale {
  metadata: { resourceVersion: string };
  spec: { replicas?: number };
}

/** StatefulSet の scale サブリソースだけを操作する。 */
export class KubernetesProvisioner implements NodeProvisioner {
  constructor(private readonly statefulSet: string) {}

  async count(): Promise<number> {
    return (await this.request("GET")).spec.replicas ?? 0;
  }

  async scale(from: number, to: number): Promise<void> {
    const scale = await this.request("GET");
    if ((scale.spec.replicas ?? 0) !== from) throw changed();
    // resourceVersion を含めて送り返すので、間に別の変更が入れば 409 になる。
    await this.request("PUT", { ...scale, spec: { replicas: to } });
  }

  private async request(method: "GET" | "PUT", body?: Scale): Promise<Scale> {
    // トークンは定期的に更新されるため、毎回読む。
    const [token, ca, namespace] = await Promise.all(
      ["token", "ca.crt", "namespace"].map((f) =>
        readFile(`${SA_DIR}/${f}`, "utf8"),
      ),
    );
    const res = await fetch(
      `https://kubernetes.default.svc/apis/apps/v1/namespaces/${namespace}/statefulsets/${this.statefulSet}/scale`,
      {
        method,
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        body: body && JSON.stringify(body),
        signal: AbortSignal.timeout(TIMEOUT_MS),
        tls: { ca },
      },
    );
    if (res.status === 409) throw changed();
    if (!res.ok) {
      console.error("Kubernetes API:", res.status, await res.text());
      throw new AppError(
        "unavailable",
        `Kubernetes API がエラーを返しました (${res.status})`,
      );
    }
    return (await res.json()) as Scale;
  }
}

/** scripts/dev.ts のスーパーバイザーを操作する（K8s を使わないローカル開発用）。 */
export class LocalProvisioner implements NodeProvisioner {
  constructor(private readonly url: string) {}

  async count(): Promise<number> {
    const res = await fetch(this.url, {
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    return ((await res.json()) as { replicas: number }).replicas;
  }

  async scale(from: number, to: number): Promise<void> {
    const res = await fetch(this.url, {
      method: "PUT",
      body: JSON.stringify({ from, to }),
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    if (res.status === 409) throw changed();
    if (!res.ok) throw new AppError("unavailable", await res.text());
  }
}

function changed(): AppError {
  return new AppError("conflict", "ノード数が同時に変更されました");
}
