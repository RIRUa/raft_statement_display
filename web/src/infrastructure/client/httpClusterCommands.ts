import type { ClusterCommands } from "@/application/ports";

async function call<T>(
  method: string,
  path: string,
  body?: unknown,
): Promise<T> {
  let res: Response;
  try {
    res = await fetch(path, {
      method,
      headers: body ? { "content-type": "application/json" } : undefined,
      body: body ? JSON.stringify(body) : undefined,
    });
  } catch {
    throw new Error("サーバーに接続できません");
  }
  const json = (await res.json().catch(() => ({}))) as { error?: string };
  if (!res.ok) throw new Error(json.error ?? `エラー (${res.status})`);
  return json as T;
}

const kvPath = (key: string) => `/api/kv?key=${encodeURIComponent(key)}`;

export const httpClusterCommands: ClusterCommands = {
  put: (key, value) => call("PUT", kvPath(key), { value }),
  delete: (key) => call("DELETE", kvPath(key)),
  get: (key) => call("GET", kvPath(key)),
  setFault: (id, fault) =>
    call("PUT", `/api/nodes/${encodeURIComponent(id)}/fault`, fault),
  addNode: () => call("POST", "/api/nodes"),
  removeNode: () => call("DELETE", "/api/nodes"),
};
