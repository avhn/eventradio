import { once } from "node:events";
import { createServer, type ServerResponse } from "node:http";
import { createStream } from "eventradio/server/sse";

/** Copy a streaming response without reading ahead of the socket.
 * @example
 * declare const target: ServerResponse;
 * await write(target, new Response("Ready"));
 */
export async function write(target: ServerResponse, response: Response) {
  const reader = response.body?.getReader();
  const controller = new AbortController();
  const { signal } = controller;
  function stop() {
    controller.abort();
    void reader?.cancel().catch(() => {});
  }
  target.once("close", stop).once("error", stop);
  try {
    if (target.destroyed) return;
    target.writeHead(response.status, Object.fromEntries(response.headers));
    // The stream can retire a slow reader before the socket drains.
    void reader?.closed.then(() => {
      if (target.writableNeedDrain) target.destroy();
    }, stop);
    while (reader) {
      const part = await reader.read();
      if (signal.aborted) return;
      if (part.done) break;
      if (!target.write(part.value)) await once(target, "drain", { signal });
    }
    target.end();
  } finally {
    target.off("close", stop).off("error", stop);
    if (!signal.aborted) stop();
    reader?.releaseLock();
  }
}

/** Serve one public feed. A new server needs a greater epoch when it loses its history.
 * @example
 * const { server, publish } = notices(3);
 * server.listen(3000, "127.0.0.1");
 * publish("note", "Welcome");
 */
export function notices(epoch: number) {
  const feed = createStream<{ note: string }>({ history: { epoch, count: 100 } });
  const server = createServer((incoming, outgoing) => {
    if (incoming.method !== "GET") return outgoing.writeHead(405, { Allow: "GET" }).end();
    const last = incoming.headers["last-event-id"];
    const request = new Request("http://localhost/notices", {
      headers: typeof last === "string" ? { "Last-Event-ID": last } : {},
    });
    void write(outgoing, feed.respond(request)).catch(() => outgoing.destroy());
  });
  return { server, publish: feed.publish };
}
