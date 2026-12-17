import { container } from "@/infrastructure/server/container";
import { assertSameOrigin, respond } from "@/infrastructure/server/http";

export const dynamic = "force-dynamic";

export const POST = (req: Request) =>
  respond(async () => {
    assertSameOrigin(req);
    return container().service.addNode();
  });

export const DELETE = (req: Request) =>
  respond(async () => {
    assertSameOrigin(req);
    return container().service.removeNode();
  });
