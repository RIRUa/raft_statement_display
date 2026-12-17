import { container } from "@/infrastructure/server/container";
import {
  assertSameOrigin,
  readJson,
  respond,
  text,
} from "@/infrastructure/server/http";

export const dynamic = "force-dynamic";

const keyOf = (req: Request) =>
  text(new URL(req.url).searchParams.get("key"), "key");

export const GET = (req: Request) =>
  respond(async () => container().service.get(keyOf(req)));

export const PUT = (req: Request) =>
  respond(async () => {
    assertSameOrigin(req);
    const { value } = await readJson(req);
    return container().service.put(keyOf(req), text(value, "value"));
  });

export const DELETE = (req: Request) =>
  respond(async () => {
    assertSameOrigin(req);
    return container().service.delete(keyOf(req));
  });
