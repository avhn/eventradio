// Run outside the DOM preload so Bun owns fetch, streaming responses and aborts.
import assert from "node:assert/strict";
import { createClient } from "eventradio";
import { createStream } from "eventradio/server/sse";
import { sse } from "eventradio/sse";
import { fakeClock } from "eventradio/testing";

const clock = fakeClock();
const events = { count: String };
const stream = createStream<typeof events>({ clock, history: { epoch: 9 } });
const cursors: (string | null)[] = [];
const closed = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
const server = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  routes: {
    "/feed/:name": {
      GET(request, server) {
        server.timeout(request, 0);
        const index = cursors.length;
        cursors.push(request.headers.get("Last-Event-ID"));
        const response = stream.respond(request, (event) => event === request.params.name);
        request.signal.addEventListener("abort", () => closed[index]!.resolve());
        stream.publish("count", index === 0 ? "first" : "last");
        return response;
      },
    },
  },
});
const first = Promise.withResolvers<void>();
const last = Promise.withResolvers<void>();
const feed = sse(`${server.url.href}feed/count`, events);
const client = createClient(
  { feed },
  {
    clock: fakeClock(),
    onError: (problem) => {
      first.reject(problem.message);
      last.reject(problem.message);
    },
  },
);
const seen: unknown[] = [];
try {
  client.events.feed.count.on((text) => {
    seen.push(JSON.parse(text));
    if (seen.length === 1) first.resolve();
    if (seen.length === 3) last.resolve();
  });
  await first.promise;
  client.pause();
  await closed[0]!.promise;
  assert.equal(clock.pending(), 0);
  stream.publish("count", "missed");
  client.resume();
  await last.promise;
  assert.deepEqual(cursors, [null, "9:1"]);
  assert.deepEqual(
    seen,
    ["first", "missed", "last"].map((data, i) => ({
      at: { epoch: 9, seq: i + 1 },
      event: "count",
      data,
    })),
  );
  client.end();
  await closed[1]!.promise;
  assert.equal(clock.pending(), 0);
} finally {
  client.end();
  await server.stop(true);
}
