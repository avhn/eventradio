import { expect, test } from "bun:test";
import { createClient, keyed } from "eventradio";
import { ordered, type Recovery, type Replay } from "eventradio/ordered";
import { testSource } from "eventradio/testing";
import { channels, webSocket } from "eventradio/websocket";
import { market } from "../examples/recipes/ordered.js";
import { setup } from "./helper.js";
import { network } from "./wire.js";

test("one post-join cut serves both listeners, even with live overlap and a later hole", async () => {
  const time = setup();
  const requests: Recovery[] = [];
  let answer!: (page: Replay) => void;
  const wire = testSource(
    {
      price: keyed(
        ordered({
          mode: "dense",
          decode: Number,
          position: (n) => n,
          snapshot: () => Promise.resolve(0),
          readSnapshot: (raw) => ({ at: 0, state: Number(raw) }),
          seed: () => ({ at: 41, state: 100 }),
          apply: (total, n) => total + n,
          replay(request) {
            requests.push(request);
            return new Promise<Replay>((resolve) => {
              answer = resolve;
            });
          },
        }),
      ),
    },
    { holdAck: true },
  );
  const client = createClient({ market: wire.source }, time);
  const channel = client.events.market.price("SUN");
  const status = channel.status.getSnapshot;
  const state = channel.value.getSnapshot;
  const a: number[] = [],
    b: number[] = [];
  channel.on((n) => a.push(n));
  client.events.market.price("SUN").on((n) => b.push(n));
  const peer = wire.at(0);
  peer.open();
  expect(peer.joins).toHaveLength(1);
  expect(requests).toHaveLength(0);
  peer.joins[0]!.joined();
  expect(status()).toMatchObject({ phase: "recovering", freshness: "stale", ready: 1 });
  expect(requests[0]).toMatchObject({ key: "SUN", after: 41, through: 41 });
  expect(state()).toEqual({ at: 41, state: 100 });
  for (const n of [44, 43, 43]) wire.raw("price", ["SUN"], n);
  expect(requests).toHaveLength(1);
  expect(a).toEqual([]);
  answer({ head: 43, end: 43, items: [43, 41, 42, 42] });
  await Promise.resolve();
  expect(status()).toMatchObject({ phase: "active", freshness: "current" });
  expect(a).toEqual([42, 43, 44]);
  expect(b).toEqual(a);
  expect(state()).toEqual({ at: 44, state: 229 });
  for (const n of [42, 45, 47, 48]) wire.raw("price", ["SUN"], n);
  expect(requests).toHaveLength(2);
  expect(requests[1]).toMatchObject({ after: 45, through: 47 });
  expect(status()).toMatchObject({ phase: "recovering", freshness: "stale", losses: 1 });
  answer({ head: 47, end: 47, items: [46, 47] });
  await Promise.resolve();
  expect(a).toEqual([42, 43, 44, 45, 46, 47, 48]);
  expect(b).toEqual(a);
  expect(status().freshness).toBe("current");
  expect(time.errors).toEqual([]);
  client.end();
  expect(time.clock.pending()).toBe(0);
});

test("a passive watch frees its key but a released increasing stream remembers its floor", () => {
  const time = setup();
  const wire = testSource(
    { price: keyed(ordered({ mode: "increasing", decode: Number, position: (n) => n })) },
    { policy: { maxKeys: 1, keepMs: 0 } },
  );
  const client = createClient({ market: wire.source }, time);
  const { price } = client.events.market;
  price("MOON").status.subscribe(() => {})();
  expect(wire.starts).toBe(0);
  const changes: number[] = [];
  const listen = () => price("SUN").on((n) => changes.push(n));
  const stop = listen();
  wire.at(0).open();
  wire.raw("price", ["SUN"], 41);
  stop();
  time.clock.advance(0);
  expect(() => price("MOON").on(() => {})).toThrow(/maxKeys/);
  listen();
  wire.at(1).open();
  for (const n of [40, 41, 47, 47]) wire.raw("price", ["SUN"], n);
  expect(changes).toEqual([41, 47]);
  expect(price("SUN").status.getSnapshot().freshness).toBe("unknown");
  client.end();
  expect(time.clock.pending()).toBe(0);
});

test("the market recipe releases unused responses on expiry and permanent refusal", async () => {
  const time = setup();
  const wire = network();
  const discarded: number[] = [];
  function error(status: number) {
    const body = new ReadableStream<Uint8Array>({
      cancel() {
        discarded.push(status);
      },
    });
    return new Response(body, { status });
  }
  const replies = [Response.json({ seq: 1, volume: 5 }), error(410), error(403)];
  const source = market(() => Promise.resolve(replies.shift()!), { make: wire.make });
  const client = createClient({ market: source }, time);
  const trade = client.events.market.trade("SUN");
  const stopped = new Promise<void>((resolve) => {
    trade.status.subscribe(() => {
      const status = trade.status.getSnapshot();
      if (status.freshness === "current")
        wire.sockets[0]!.message('{"event":"trade","key":"SUN","data":{"seq":3,"volume":1}}');
      if (status.phase === "refused") resolve();
    });
  });
  trade.on(() => {});
  wire.sockets[0]!.open();
  wire.sockets[0]!.message('{"type":"joined","id":1}');
  await stopped;
  expect(discarded).toEqual([410, 403]);
  expect(time.errors.map((e) => e.code)).toEqual(["refused"]);
  expect(trade.value.getSnapshot()).toBeUndefined();
  client.end();
  expect(time.clock.pending()).toBe(0);
});

test("the market recipe requests a symbol snapshot after the join and a range after a gap", async () => {
  const time = setup();
  const wire = network();
  const urls: string[] = [];
  const source = market(
    (url, init) => {
      urls.push(url);
      if (init.signal?.aborted) throw new Error("The request was already cancelled.");
      return Promise.resolve(
        Response.json(
          urls.length === 1
            ? { seq: 2, volume: 4 }
            : {
                head: 4,
                end: 4,
                items: [
                  { seq: 3, volume: 1 },
                  { seq: 4, volume: 2 },
                ],
              },
        ),
      );
    },
    { make: wire.make },
  );
  const client = createClient({ market: source }, time);
  const trade = client.events.market.trade("SUN+C");
  const log: number[] = [];
  function ready() {
    return new Promise<void>((resolve) => {
      const stop = trade.status.subscribe(() => {
        if (trade.status.getSnapshot().freshness !== "current") return;
        stop();
        resolve();
      });
    });
  }
  const first = ready();
  trade.on((change) => log.push(change.seq));
  const socket = wire.sockets[0]!;
  socket.open();
  expect(urls).toEqual([]);
  socket.message('{"type":"joined","id":1}');
  await first;
  const next = ready();
  socket.message('{"event":"trade","key":"SUN+C","data":{"seq":4,"volume":2}}');
  await next;
  expect(urls).toEqual([
    "https://market.example/snapshot?symbol=SUN%2BC",
    "https://market.example/range?symbol=SUN%2BC&after=2&limit=100",
  ]);
  expect(trade.value.getSnapshot()).toEqual({ at: 4, state: 7 });
  expect(log).toEqual([3, 4]);
  expect(time.errors).toEqual([]);
  client.end();
  expect(time.clock.pending()).toBe(0);
});

test("a released keyed stream keeps numeric positions but no checkpoint or event payload", async () => {
  const time = setup();
  const keys: (string | undefined)[] = [];
  const requests: Recovery[] = [];
  const kinds: string[] = [];
  const seen: number[] = [];
  const at = (seq: number) => ({ epoch: 2, seq });
  const item = (seq: number) => ({ ...at(seq), data: "not part of a position" });
  const wire = testSource({
    price: keyed(
      ordered({
        mode: "dense",
        decode: (raw) => item(Number(raw)),
        position: (event) => event,
        seed(key) {
          keys.push(key);
          return { at: item(41), state: 100 };
        },
        replay(request) {
          kinds.push("replay");
          requests.push(request);
          return Promise.resolve({ head: at(42), end: at(42), items: [42] });
        },
        snapshot(request) {
          kinds.push("snapshot");
          requests.push(request);
          return Promise.resolve(42);
        },
        readSnapshot: (raw) => ({ at: item(Number(raw)), state: 125 }),
        apply: (state) => state + 25,
      }),
    ),
  });
  const client = createClient({ market: wire.source }, time);
  const price = () => client.events.market.price("SUN");
  const listen = () => price().on((event) => seen.push(event.seq));
  const stop = listen();
  wire.at(0).open();
  await Promise.resolve();
  wire.raw("price", ["SUN"], 42);
  stop();
  time.clock.advance(101);
  expect(price().value.getSnapshot()).toBeUndefined();
  listen();
  wire.at(1).open();
  await Promise.resolve();
  wire.raw("price", ["SUN"], 42);
  expect(keys).toEqual(["SUN"]);
  expect(kinds).toEqual(["replay", "snapshot"]);
  expect(requests.map(({ after }) => after)).toEqual([at(41), at(42)]);
  expect(requests.map(({ through }) => through)).toEqual([at(41), at(42)]);
  expect(price().value.getSnapshot()).toEqual({ at: at(42), state: 125 });
  expect(seen).toEqual([42]);
  expect(time.errors).toEqual([]);
  client.end();
  expect(time.clock.pending()).toBe(0);
});

test("increasing streams never read a released event to compare the next sample", () => {
  const time = setup();
  let released = false;
  const wire = testSource({
    price: ordered({
      mode: "increasing",
      decode: (raw) => ({ epoch: 0, seq: Number(raw) }),
      position: (sample) => sample,
    }),
  });
  const client = createClient({ market: wire.source }, time);
  const seen: number[] = [];
  const price = client.events.market.price;
  const listen = () => price.on((sample) => seen.push(sample.seq));
  const stop = listen();
  wire.at(0).open();
  wire.emit("price", {
    epoch: 0,
    get seq() {
      if (released) throw new Error("This sample has been released.");
      return 41;
    },
  });
  stop();
  time.clock.advance(101);
  released = true;
  listen();
  wire.at(1).open();
  wire.raw("price", 41);
  wire.raw("price", 42);
  expect(seen).toEqual([41, 42]);
  expect(time.errors).toEqual([]);
  client.end();
  expect(time.clock.pending()).toBe(0);
});

test("an increasing sample still needs an integer position", () => {
  const time = setup();
  const wire = testSource({
    price: ordered({ mode: "increasing", decode: Number, position: Number }),
  });
  const client = createClient({ market: wire.source }, time);
  const { price } = client.events.market;
  const seen: number[] = [];
  price.on((n) => seen.push(n));
  wire.at(0).open();
  wire.raw("price", 1.5);
  expect(seen).toEqual([]);
  expect(price.value.getSnapshot()).toBeUndefined();
  expect(time.errors.map((error) => error.code)).toEqual(["decode"]);
  client.end();
  expect(time.clock.pending()).toBe(0);
});

test("only an acknowledging WebSocket protocol gates the snapshot on a server reply", async () => {
  for (const protocol of [undefined, channels]) {
    const { sockets, make } = network();
    let requests = 0;
    const count = ordered({
      mode: "dense",
      decode: Number,
      position: (n) => n,
      snapshot() {
        requests++;
        return Promise.resolve(41);
      },
      readSnapshot: (raw) => ({ at: Number(raw), state: Number(raw) }),
      apply: (n) => n + 1,
    });
    const feed = webSocket("wss://example.org", { count }, { make, ...(protocol && { protocol }) });
    const live = createClient({ feed }, setup());
    const channel = live.events.feed.count;
    const seen: number[] = [];
    channel.on((n) => seen.push(n));
    const socket = sockets[0]!;
    socket.open();
    await Promise.resolve();
    if (protocol) {
      expect(requests).toBe(0);
      expect(channel.status.getSnapshot()).toMatchObject({
        phase: "joining",
        freshness: "unknown",
      });
      expect(socket.sent).toEqual(['{"join":"count","id":1}']);
      socket.message('{"type":"joined","id":1}');
      await Promise.resolve();
    } else expect(socket.sent).toEqual([]);
    expect(requests).toBe(1);
    expect(channel.status.getSnapshot()).toMatchObject({ phase: "active", freshness: "current" });
    expect(channel.value.getSnapshot()).toEqual({ at: 41, state: 41 });
    expect(seen).toEqual([]);
    live.end();
  }
});
