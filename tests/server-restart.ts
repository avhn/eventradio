// Run without the DOM preload so the client uses native sockets and streaming fetch.
import assert from "node:assert/strict";
import { createClient, type Store } from "eventradio";
import { createHub, type HubConnection, type ServerPosition } from "eventradio/server";
import { createStream } from "eventradio/server/sse";
import { sse } from "eventradio/sse";
import { fakeClock } from "eventradio/testing";
import { channels, webSocket } from "eventradio/websocket";
import { events } from "./server-events.js";

const clock = fakeClock();
const cursors: (string | null)[] = [];
function feeds(epoch: number) {
  const history = { epoch, count: 2 };
  const hub = createHub<typeof events>({
    clock,
    history,
    authorize: (_, event, key) => event === "delta" && key === undefined,
  });
  const stream = createStream<typeof events>({ clock, history });
  return { hub, stream };
}

function listen({ hub, stream }: ReturnType<typeof feeds>) {
  return Bun.serve<{ client?: HubConnection }>({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request, host) {
      if (host.upgrade(request, { data: {} })) return;
      if (new URL(request.url).pathname === "/history") return hub.respond(request, null);
      cursors.push(request.headers.get("Last-Event-ID"));
      return stream.respond(request);
    },
    websocket: {
      open(socket) {
        socket.data.client = hub.open(socket, null);
      },
      message(socket, frame) {
        socket.data.client?.message(frame);
      },
      close(socket) {
        socket.data.client?.close();
      },
    },
  });
}

function until<T>(store: Store<T>, ready: (value: T) => boolean) {
  return new Promise<void>((resolve) => {
    const stop = store.subscribe(check);
    function check() {
      if (!ready(store.getSnapshot())) return;
      stop();
      resolve();
    }
    check();
  });
}

let current = feeds(3);
let server = listen(current);
const errors: string[] = [];
const client = createClient(
  {
    socket: webSocket(() => ({ url: `ws://127.0.0.1:${server.port}` }), events, {
      protocol: channels,
    }),
    stream: sse(() => ({ url: server.url.href }), { ...events, expired: String }),
  },
  { clock, onError: ({ code }) => errors.push(code) },
);
const { socket, stream } = client.events;
const live: number[] = [],
  resumed: number[] = [];
const active = () =>
  Promise.all(
    [socket, stream].map(({ delta }) => until(delta.status, (s) => s.phase === "active")),
  );
async function read(after?: ServerPosition): Promise<unknown> {
  const url = new URL("/history?event=delta", server.url);
  if (after) url.searchParams.set("after", JSON.stringify(after));
  const response = await fetch(url);
  assert.equal(response.status, 200);
  return response.json();
}
async function publish(amount: number) {
  await current.hub.publish("delta", amount);
  return current.stream.publish("delta", amount);
}
async function both(amount: number) {
  const at = await publish(amount);
  for (const { delta } of [socket, stream]) {
    await until(delta.value, (change) => change?.data === amount);
    assert.deepEqual(delta.value.getSnapshot(), { at, data: amount });
  }
  return at;
}
async function stop() {
  await server.stop(true);
  await Promise.all(
    Object.values(client.status).map((status) => until(status, (s) => s.phase === "waiting")),
  );
}
async function restart() {
  server = listen(current);
  clock.advance(3000);
  await active();
}

try {
  socket.delta.on(({ data }) => live.push(data));
  stream.delta.on(({ data }) => resumed.push(data));
  stream.expired.on(() => {});
  await active();
  const first = await both(10);
  await stop();
  const missed = await publish(20);
  await restart();
  await until(stream.delta.value, (change) => change?.data === 20);
  assert.deepEqual(await read(first), {
    head: missed,
    end: missed,
    items: [{ at: missed, data: 20 }],
  });
  const last = await both(30);

  // Losing the logs is different from restarting only the listener. Neither old cursor is valid.
  await stop();
  current = feeds(4);
  await restart();
  await until(stream.expired.value, (value) => value !== undefined);
  const reset = { epoch: 4, seq: 0 };
  assert.deepEqual(JSON.parse(stream.expired.value.getSnapshot()!), { head: reset });
  assert.equal(await read(last), "expired");
  assert.deepEqual(await read(), { at: reset, state: null });
  assert.deepEqual(await both(40), { epoch: 4, seq: 1 });
  assert.deepEqual(cursors, [null, "3:1", "3:3"]);
  assert.deepEqual(errors, Array(4).fill("transport"));
} finally {
  client.end();
  await server.stop(true);
}
assert.equal(clock.pending(), 0);
console.log(JSON.stringify({ live, resumed }));
