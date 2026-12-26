import { expect, test } from "bun:test";
import { createClient, type Stop } from "eventradio";
import { ordered, type Replay } from "eventradio/ordered";
import { socketIO } from "eventradio/socket-io";
import { sse } from "eventradio/sse";
import { fromStore } from "eventradio/store";
import { testSource } from "eventradio/testing";
import { webSocket } from "eventradio/websocket";
import { setup } from "./helper.js";
import { Peer } from "./socket-io-peer.js";
import { request } from "./stream.js";
import { network } from "./wire.js";

for (const reason of ["decode", "overflow", "retry"] as const) {
  test(`a source ${reason} chooses the right proof for every wanted channel`, async () => {
    const time = setup();
    const requests: string[] = [];
    const rule = ordered({
      mode: "dense",
      decode: Number,
      position: (n) => n,
      snapshot() {
        requests.push("snapshot");
        return Promise.resolve(1);
      },
      readSnapshot: (raw) => ({ at: Number(raw), state: Number(raw) }),
      replay() {
        requests.push("replay");
        return Promise.resolve({ head: 1, end: 1, items: [] });
      },
      apply: (state) => state + 1,
    });
    const feed = testSource({ a: rule, b: rule });
    const client = createClient({ feed: feed.source }, time);
    for (const channel of Object.values(client.events.feed)) channel.on(() => {});
    feed.at(0).open();
    await Promise.resolve();
    feed.at(0).fail(reason);
    time.clock.advance(125);
    feed.at(1).open();
    const proof = reason === "retry" ? "replay" : "snapshot";
    expect(requests).toEqual(["snapshot", "snapshot", proof, proof]);
    await Promise.resolve();
    for (const channel of Object.values(client.events.feed))
      expect(channel.status.getSnapshot()).toMatchObject({ freshness: "current", losses: 1 });
    client.end();
    expect(time.clock.pending()).toBe(0);
  });
}

test("proof completed after the stable window resets backoff without another join", async () => {
  const time = setup();
  const cut = Promise.withResolvers<number>();
  const feed = testSource(
    {
      n: ordered({
        mode: "dense",
        decode: Number,
        position: (n) => n,
        snapshot: () => cut.promise,
        readSnapshot: (raw) => ({ at: Number(raw), state: Number(raw) }),
        apply: (state) => state + 1,
      }),
    },
    { policy: { stableMs: 10 } },
  );
  const client = createClient({ feed: feed.source }, time);
  client.events.feed.n.on(() => {});
  feed.at(0).fail("retry");
  time.clock.advance(125);
  feed.at(1).open();
  feed.emit("n", 42);
  time.clock.advance(10);
  expect(client.status.feed.getSnapshot().failures).toBe(1);
  cut.resolve(41);
  await cut.promise;
  expect(client.events.feed.n.status.getSnapshot().freshness).toBe("current");
  expect(client.status.feed.getSnapshot().failures).toBe(0);
  feed.at(1).down();
  expect(client.status.feed.getSnapshot().retryAt).toBe(time.clock.now() + 125);
  client.end();
});

for (const transport of ["SSE", "WebSocket", "Socket.IO"]) {
  test(`${transport} keeps the ordered age limit from first receipt, not readiness`, async () => {
    const time = setup();
    const socket = network();
    const peer = new Peer();
    let stream!: ReturnType<typeof request>;
    const page = Promise.withResolvers<Replay>();
    let pages = 0;
    const events = {
      message: ordered({
        mode: "dense",
        decode: Number,
        position: (n) => n,
        limits: { count: 16, bytes: 16384, ageMs: 10 },
        seed: () => ({ at: 0, state: 0 }),
        snapshot: () => Promise.resolve(0),
        readSnapshot: (raw) => ({ at: Number(raw), state: Number(raw) }),
        replay: () => (++pages === 1 ? page.promise : new Promise<Replay>(() => {})),
        apply: (state) => state + 1,
      }),
    };
    const feed =
      transport === "SSE"
        ? sse("https://example.org/feed", events, {
            fetch(url, init) {
              stream = request(url, init);
              return stream.response.promise;
            },
          })
        : transport === "WebSocket"
          ? webSocket("wss://example.org/feed", events, {
              make: socket.make,
              protocol: {
                waitForReady: true,
                read: (data) => (data === "ready" ? { type: "ready" } : { event: "message", data }),
              },
            })
          : socketIO(peer, events);
    const client = createClient({ feed }, time);
    const { message } = client.events.feed;
    const seen: number[] = [];
    message.on((n) => seen.push(n));
    if (transport === "SSE") {
      await stream.reply();
      await stream.push("data: 3\n");
      time.clock.advance(3);
      await stream.push("\n");
    } else if (transport === "WebSocket") {
      const wire = socket.sockets[0]!;
      wire.open();
      wire.message("3");
      time.clock.advance(3);
      wire.message("ready");
    } else {
      peer.incoming("message", 3);
      time.clock.advance(3);
      peer.up();
    }
    time.clock.advance(3);
    page.resolve({ head: 2, end: 1, next: "last", items: [1] });
    await page.promise;
    expect(pages).toBe(2);
    expect(seen).toEqual([1]);
    time.clock.advance(4);
    expect(time.errors.map((p) => p.code)).toEqual(["overflow"]);
    expect(message.status.getSnapshot().freshness).toBe("stale");
    expect(client.status.feed.getSnapshot().phase).toBe("open");
    client.end();
    expect(time.clock.pending()).toBe(0);
  });
}

for (const outcome of ["superseded", "throw", "late"] as const) {
  test(`a slow ${outcome} store sample checks age only at publication`, () => {
    const time = setup();
    let notify!: Stop;
    let value = 0;
    const feed = fromStore(
      {
        subscribe(fn) {
          notify = fn;
          return () => {};
        },
        getSnapshot() {
          if (value) return value;
          time.clock.jump(10);
          value++;
          if (outcome === "throw") throw new Error("The sample is invalid.");
          if (outcome === "superseded") notify();
          return 0;
        },
      },
      { limits: { count: 8, bytes: 4096, ageMs: 10 } },
    );
    const client = createClient({ feed }, time);
    const seen: number[] = [];
    client.events.feed.update.on((n) => seen.push(n));
    const superseded = outcome === "superseded";
    expect(seen).toEqual(superseded ? [1] : []);
    expect(time.errors.map((p) => p.code)).toEqual(
      superseded ? [] : [outcome === "throw" ? "decode" : "overflow"],
    );
    client.end();
    expect(time.clock.pending()).toBe(0);
  });
}
