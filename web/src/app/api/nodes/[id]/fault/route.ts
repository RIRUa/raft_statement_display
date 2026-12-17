import { container } from "@/infrastructure/server/container";
import {
  assertSameOrigin,
  flag,
  readJson,
  respond,
} from "@/infrastructure/server/http";

export const dynamic = "force-dynamic";

export const PUT = (req: Request, ctx: { params: Promise<{ id: string }> }) =>
  respond(async () => {
    assertSameOrigin(req);
    const body = await readJson(req);
    await container().service.setFault((await ctx.params).id, {
      stopped: flag(body.stopped, "stopped"),
      isolated: flag(body.isolated, "isolated"),
    });
  });
