// A local server that plays the recorded session in each shape the old libraries expect.
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import type { ServerWebSocket } from "bun";
import { Server } from "socket.io";
import { answer, parts, type Recorded } from "./shared/transcript.ts";

export interface Received {
  /** Commands the app sent, in order. */
  readonly commands: unknown[];
  /** Everything the custom socket received, by name, in order. */
  readonly order: string[];
  /** The path and query of each request for a room. */
  readonly rooms: string[];
  /** One entry for each HTTP stream request. */
  readonly requests: { method: string; lastEventId: string | null; body: string }[];
}

type Data = { path: string; topics: Set<string> };

const cors = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Headers": "*",
};

function eventText(items: readonly Recorded[], from: number) {
  return items
    .map(
      (item, i) => `id: ${from + i}\nevent: ${item.event}\ndata: ${JSON.stringify(item.data)}\n\n`,
    )
    .join("");
}

// A response that sends its text and then either stays open or ends like a dropped stream.
function stream(text: string, open: boolean) {
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(new TextEncoder().encode(`retry: 20\n\n${text}`));
      if (!open) controller.close();
    },
  });
  return new Response(body, {
    headers: { ...cors, "Content-Type": "text/event-stream", "Cache-Control": "no-store" },
  });
}

/** Start the server on free ports. The page argument serves the files of the browser check. */
export async function startServer(page?: (path: string) => Response | undefined) {
  const received: Received = { commands: [], order: [], rooms: [], requests: [] };
  let sockets = 0;

  function play(socket: ServerWebSocket<Data>) {
    const part = sockets++;
    for (const item of parts[part] ?? []) {
      if (socket.data.path === "/custom")
        socket.send(JSON.stringify({ op: "msg", topic: item.event, body: item.data }));
      else socket.send(JSON.stringify(item));
    }
    // Restart a moment later, after what the app had waiting has arrived.
    if (part === 0) setTimeout(() => socket.close(1012), 30);
  }

  const web = Bun.serve<Data>({
    port: 0,
    idleTimeout: 0,
    async fetch(request, server) {
      const { pathname, search } = new URL(request.url);
      const room = pathname.startsWith("/parties/");
      if (room) received.rooms.push(pathname + search);
      if (room || pathname === "/ws" || pathname === "/custom") {
        const data = { path: room ? "/ws" : pathname, topics: new Set<string>() };
        return server.upgrade(request, { data })
          ? undefined
          : new Response("Upgrade", { status: 426 });
      }
      if (request.method === "OPTIONS") return new Response(null, { headers: cors });
      if (pathname === "/events" || pathname === "/answer") {
        const lastEventId = request.headers.get("last-event-id");
        const body = await request.text();
        received.requests.push({ method: request.method, lastEventId, body });
        if (pathname === "/answer")
          return stream(
            answer.map((word) => `event: word\ndata: ${word}\n\n`).join("") +
              // With ?cut the stream ends before the answer is complete.
              (request.url.endsWith("?cut") ? "" : "event: done\ndata: ok\n\n"),
            false,
          );
        // The client says where it stopped, so the server knows which part comes next.
        const first = parts[0]!.length;
        if (lastEventId === null) return stream(eventText(parts[0]!, 1), false);
        return stream(Number(lastEventId) === first ? eventText(parts[1]!, first + 1) : "", true);
      }
      return page?.(pathname) ?? new Response("Not found", { status: 404 });
    },
    websocket: {
      open(socket) {
        if (socket.data.path === "/ws") play(socket);
      },
      message(socket, text) {
        const frame = JSON.parse(String(text)) as { op?: string; topic?: string };
        if (socket.data.path === "/custom")
          received.order.push(frame.op === "sub" ? `sub:${frame.topic}` : frame.op!);
        if (socket.data.path === "/ws") received.commands.push(frame);
        else if (frame.op === "auth") {
          received.commands.push(frame);
          socket.send(JSON.stringify({ op: "ready" }));
        } else if (frame.op === "ping") socket.send(JSON.stringify({ op: "pong" }));
        else if (frame.op === "sub" && frame.topic) {
          socket.data.topics.add(frame.topic);
          if (socket.data.topics.size === 2) play(socket);
        } else received.commands.push(frame);
      },
    },
  });

  const http = createServer();
  const io = new Server(http, { cors: { origin: "*" }, serveClient: false });
  let namespaces = 0;
  io.on("connection", (socket) => {
    socket.on("seen", (id: number, done: (ok: boolean) => void) => {
      received.commands.push({ seen: id });
      done(true);
    });
    const part = namespaces++;
    setTimeout(() => {
      for (const item of parts[part] ?? []) socket.emit(item.event, item.data);
      // Drop the transport, as a restart would. The client reconnects by itself.
      if (part === 0) setTimeout(() => socket.conn.close(), 20);
    }, 20);
  });
  await new Promise<void>((done) => http.listen(0, done));

  return {
    received,
    origin: `http://localhost:${web.port}`,
    ws: `ws://localhost:${web.port}`,
    io: `http://localhost:${(http.address() as AddressInfo).port}`,
    async close() {
      await io.close();
      await web.stop(true);
    },
  };
}
