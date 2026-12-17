import { AppError, type ErrorCode } from "@/application/errors";

const statuses: Record<ErrorCode, number> = {
  invalid: 400,
  forbidden: 403,
  notFound: 404,
  alreadyExists: 409,
  conflict: 409,
  noLeader: 503,
  timeout: 504,
  unavailable: 502,
};

export async function respond(run: () => Promise<unknown>): Promise<Response> {
  try {
    return Response.json((await run()) ?? {});
  } catch (e) {
    if (e instanceof AppError) {
      return Response.json(
        { error: e.message },
        { status: statuses[e.code] },
      );
    }
    console.error(e);
    return Response.json({ error: "内部エラー" }, { status: 500 });
  }
}

/** 他サイトのページから、利用者のブラウザ経由で操作されるのを防ぐ。 */
export function assertSameOrigin(req: Request): void {
  const site = req.headers.get("sec-fetch-site");
  if (site !== null && site !== "same-origin") {
    throw new AppError("forbidden", "別のサイトからの操作は受け付けません");
  }
}

export async function readJson(req: Request): Promise<Record<string, unknown>> {
  const body: unknown = await req.json().catch(() => null);
  if (typeof body !== "object" || body === null) {
    throw new AppError("invalid", "JSON オブジェクトが必要です");
  }
  return body as Record<string, unknown>;
}

export function text(value: unknown, name: string): string {
  if (typeof value !== "string") {
    throw new AppError("invalid", `${name} は文字列でなければなりません`);
  }
  return value;
}

export function flag(value: unknown, name: string): boolean {
  if (typeof value !== "boolean") {
    throw new AppError("invalid", `${name} は真偽値でなければなりません`);
  }
  return value;
}
