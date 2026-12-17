import { watchCluster } from "@/application/watchCluster";
import { container } from "@/infrastructure/server/container";

export const dynamic = "force-dynamic";

export function GET(req: Request): Response {
  const { gateway, directory } = container();
  const stop = new AbortController();
  const encoder = new TextEncoder();
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      req.signal.addEventListener("abort", () => stop.abort());
      watchCluster(
        gateway,
        directory,
        (m) => {
          if (stop.signal.aborted) return;
          try {
            controller.enqueue(encoder.encode(`data: ${JSON.stringify(m)}\n\n`));
          } catch {
            stop.abort(); // ブラウザが既に切断している
          }
        },
        stop.signal,
      );
    },
    cancel: () => stop.abort(),
  });
  return new Response(body, {
    headers: {
      "content-type": "text/event-stream",
      // no-transform は、圧縮のために配信が溜め込まれるのを防ぐ。
      "cache-control": "no-cache, no-transform",
    },
  });
}
