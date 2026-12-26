import { expect, test } from "bun:test";
import { createClient, keyed, type Problem } from "eventradio";
import { channels, webSocket } from "eventradio/websocket";

test("a server close opens another socket and joins the room again with a new id", async () => {
  let opens = 0;
  const requests: string[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request, server) {
      if (!server.upgrade(request)) return new Response(null, { status: 400 });
    },
    websocket: {
      open() {
        opens++;
      },
      message(socket, message) {
        requests.push(String(message));
        socket.send(JSON.stringify({ type: "joined", id: opens }));
        socket.send(JSON.stringify({ event: "quote", key: "NOVA", data: opens * 10 }));
        if (opens === 1) socket.close(1000);
      },
    },
  });
  const errors: Problem[] = [];
  const feed = webSocket(
    `ws://127.0.0.1:${server.port}/feed`,
    { quote: keyed(Number) },
    {
      protocol: channels,
      retryMinMs: 2,
      retryMaxMs: 4,
    },
  );
  const live = createClient({ feed }, { onError: (problem) => errors.push(problem) });
  const log: number[] = [];
  try {
    await new Promise<void>((resolve, reject) => {
      const timeout = setTimeout(
        () => reject(new Error("feed.quote: Check the server's second answer.")),
        2000,
      );
      live.events.feed.quote("NOVA").on((value) => {
        log.push(value);
        if (log.length === 2) {
          clearTimeout(timeout);
          resolve();
        }
      });
    });
    expect(log).toEqual([10, 20]);
    expect(opens).toBe(2);
    expect(live.status.feed.getSnapshot().ready).toBe(2);
    expect(requests).toEqual([
      '{"join":"quote","key":"NOVA","id":1}',
      '{"join":"quote","key":"NOVA","id":2}',
    ]);
    expect(errors.map((problem) => problem.code)).toEqual(["transport"]);
  } finally {
    live.end();
    await server.stop(true);
  }
});
