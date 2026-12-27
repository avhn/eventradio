import { expect, test } from "bun:test";
import { createClient, keyed, latest } from "eventradio";
import { local } from "eventradio/local";
import { fromStore } from "eventradio/store";
import { faults, record, testSource, type FaultPlan } from "eventradio/testing";
import { webSocket } from "eventradio/websocket";
import { setup } from "./helper.js";
import { network } from "./wire.js";

function run(plan: FaultPlan) {
  const time = setup();
  const wire = testSource({ sample: Number });
  const noisy = faults(wire.source, plan);
  const live = createClient({ feed: noisy.source }, time);
  const seen: number[] = [];
  live.events.feed.sample.on((n) => seen.push(n));
  wire.at(0).open();
  for (let i = 1; i <= 40; i++) wire.emit("sample", i);
  const immediate = seen.slice();
  time.clock.advance(plan.delayMs ?? 25);
  live.end();
  expect(time.clock.pending()).toBe(0);
  expect(time.clock.draws()).toBe(0);
  return { seen, immediate, log: noisy.read() };
}

test("a seed alone enables repeatable faults", () => {
  const first = run({ seed: 6 });
  expect(first.log.length).toBeGreaterThan(0);
  expect(run({ seed: 6 })).toEqual(first);
});

test("the default history keeps the last 512 decisions without changing earlier reads", () => {
  const time = setup();
  const bus = local({ n: Number });
  const noisy = faults(bus.source, { seed: 1, drop: 1 });
  const live = createClient({ bus: noisy.source }, time);
  live.events.bus.n.on(() => {});
  bus.emit("n", 1);
  const first = noisy.read();
  for (let n = 2; n <= 513; n++) bus.emit("n", n);
  expect(first).toEqual([{ n: 1, event: "n", action: "drop" }]);
  expect(noisy.read().map(({ n }) => n)).toEqual(Array.from({ length: 512 }, (_, i) => i + 2));
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("seed and plan alone reproduce the fault list and the resulting deliveries", () => {
  const plan = {
    seed: 0,
    drop: 0.2,
    repeat: 0.2,
    delay: 0.2,
    reorder: 0.2,
    corrupt: 0.1,
    delayMs: 10,
  };
  const first = run(plan);
  expect(first).toEqual(run(plan));
  expect(first).not.toEqual(run({ ...plan, seed: 1 }));
  expect(new Set(first.log.map((row) => row.action))).toEqual(
    new Set(["drop", "repeat", "delay", "reorder", "corrupt"]),
  );
  const all = Array.from({ length: 40 }, (_, i) => i + 1);
  expect(run({ seed: 1, repeat: 1 }).seen).toEqual(all.flatMap((n) => [n, n]));
  expect(run({ seed: 1, drop: 1 }).seen).toEqual([]);
  const later = run({ seed: 1, delay: 1, delayMs: 10 });
  expect(later.immediate).toEqual([]);
  expect(later.seen).toEqual(all);
  expect(run({ seed: 1, reorder: 1 }).seen).toEqual(all.map((n) => (n % 2 ? n + 1 : n - 1)));
  expect(run({ seed: 1, corrupt: 1 }).seen).toEqual(all.map(() => 0));
  expect(run({ seed: 1, drop: 1, history: 2 }).log).toEqual([
    { n: 39, event: "sample", action: "drop" },
    { n: 40, event: "sample", action: "drop" },
  ]);
});

test("invalid probabilities, times, seeds and log bounds fail before the producer starts", () => {
  const wire = testSource({ n: Number });
  for (const patch of [
    { seed: -1 },
    { seed: 2 ** 32 },
    { seed: 0.5 },
    { delay: -1 },
    { reorder: Infinity },
    { drop: 0.6, cut: 0.5 },
    { repeat: NaN },
    { delayMs: 0 },
    { history: 0 },
  ]) {
    expect(() => faults(wire.source, { seed: 1, ...patch })).toThrow(RangeError);
  }
  expect(wire.starts).toBe(0);
});

test("null fault probabilities and bounds are not omitted options", () => {
  const wire = testSource({ n: Number });
  for (const patch of [{ drop: null }, { history: null }, { delayMs: null }])
    expect(() => faults(wire.source, { seed: 1, ...patch } as never)).toThrow(RangeError);
});

test("a fault log uses exactly the validated history limit", () => {
  const wire = testSource({ n: Number });
  let reads = 0;
  const noisy = faults(wire.source, {
    seed: 1,
    drop: 1,
    get history() {
      return ++reads === 1 ? 1 : Infinity;
    },
  });
  const live = createClient({ feed: noisy.source }, setup());
  live.events.feed.n.on(() => {});
  wire.at(0).open();
  for (const n of [1, 2, 3]) wire.emit("n", n);
  expect(noisy.read()).toEqual([{ n: 3, event: "n", action: "drop" }]);
  live.end();
});

test("reordering is local to a join, times out, and never logs a key or value", () => {
  const time = setup();
  const wire = testSource({ post: keyed(String) });
  const noisy = faults(wire.source, { seed: 1, reorder: 1, delayMs: 5 });
  const live = createClient({ feed: noisy.source }, time);
  const seen: string[] = [];
  for (const key of ["private A", "private B"]) live.events.feed.post(key).on((v) => seen.push(v));
  wire.at(0).open();
  wire.raw("post", ["private A"], "private one");
  wire.raw("post", ["private B"], "private two");
  wire.raw("post", ["private B"], "private three");
  time.clock.advance(4);
  expect(seen).toEqual(["private three", "private two"]);
  time.clock.advance(1);
  expect(seen).toEqual(["private three", "private two", "private one"]);
  expect(JSON.stringify(noisy.read())).not.toContain("private");
  expect(noisy.read().map((row) => row.n)).toEqual([1, 2]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a second arrival at the reorder deadline cannot swap with an overdue input", () => {
  const time = setup();
  const bus = local({ n: Number });
  const noisy = faults(bus.source, { seed: 1, reorder: 1, delayMs: 5 });
  const live = createClient({ bus: noisy.source }, time);
  const seen: number[] = [];
  live.events.bus.n.on((n) => seen.push(n));
  bus.emit("n", 1);
  time.clock.jump(5);
  bus.emit("n", 2);
  expect(seen).toEqual([1]);
  time.clock.advance(5);
  expect(seen).toEqual([1, 2]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("an early timer after a wall clock correction does not shorten a delay", () => {
  const time = setup();
  let correction = 0;
  const clock = { ...time.clock, now: () => time.clock.now() - correction };
  const bus = local({ n: Number });
  const noisy = faults(bus.source, { seed: 1, delay: 1, delayMs: 5 });
  const live = createClient({ bus: noisy.source }, { clock });
  const seen: number[] = [];
  live.events.bus.n.on(() => seen.push(clock.now()));
  bus.emit("n", 1);
  correction = 1;
  clock.advance(5);
  expect(seen).toEqual([]);
  clock.advance(1);
  expect(seen).toEqual([5]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("delayed inputs never move to a new join, a replacement attempt or a later login", () => {
  const time = setup();
  const wire = testSource({ n: Number }, { policy: { keepMs: 1, retryMinMs: 1 } });
  const noisy = faults(wire.source, { seed: 13, delay: 1, delayMs: 10 });
  const live = createClient({ feed: noisy.source }, time);
  const other = createClient({ feed: noisy.source }, time);
  const seen: number[] = [];
  const listen = () => live.events.feed.n.on((v) => seen.push(v));
  const stop = listen();
  expect(() => other.events.feed.n.on(() => {})).toThrow(/feed.n/);
  wire.at(0).open();
  wire.raw("n", 1);
  stop();
  time.clock.advance(1);
  listen();
  wire.at(1).open();
  wire.raw("n", 2);
  wire.at(1).down();
  time.clock.advance(1);
  wire.at(2).open();
  wire.at(1).joins[0]!.receive(99);
  wire.raw("n", 3);
  time.clock.advance(10);
  expect(seen).toEqual([3]);
  wire.raw("n", 4);
  live.end();
  other.end();
  wire.at(2).joins[0]!.receive(5);
  expect(noisy.read()).toHaveLength(4);
  expect(time.clock.pending()).toBe(0);
});

test("an ordinary borrowed disconnect waits for the same peer to reopen", () => {
  const time = setup();
  const wire = testSource({ n: Number }, { owner: "borrowed" });
  const noisy = faults(wire.source, { seed: 1, drop: 0 });
  const live = createClient({ feed: noisy.source }, time);
  const seen: number[] = [];
  live.events.feed.n.on((n) => seen.push(n));
  const peer = wire.at(0);
  peer.open();
  peer.down();
  time.clock.advance(125);
  expect(live.status.feed.getSnapshot().phase).toBe("offline");
  expect(wire.starts).toBe(1);
  expect(peer.stops).toBe(0);
  peer.open();
  wire.emit("n", 1);
  expect(seen).toEqual([1]);
  expect(time.errors).toEqual([]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("on a cut the client retries the connection or attachment, not the borrowed producer", () => {
  for (const owner of ["owned", "borrowed"] as const) {
    const time = setup();
    const wire = testSource({ n: latest(Number) }, { owner });
    const noisy = faults(wire.source, { seed: 1, cut: 1 });
    const live = createClient({ feed: noisy.source }, time);
    const { n } = live.events.feed;
    n.on(() => {});
    wire.at(0).open();
    wire.emit("n", 1);
    expect(noisy.read()).toEqual([{ n: 1, action: "cut", event: "n" }]);
    expect(n.status.getSnapshot().freshness).toBe("stale");
    expect(n.value.getSnapshot()).toBeUndefined();
    expect(wire.at(0).stops).toBe(1);
    expect(wire.starts).toBe(1);
    time.clock.advance(125);
    expect(wire.starts).toBe(2);
    live.end();
    expect(time.clock.pending()).toBe(0);
  }
});

test("bounded delays break coverage at the count, byte and age limits, even on a late wake", () => {
  for (const mode of ["count", "bytes", "oversized", "age", "late"]) {
    const time = setup();
    const count = mode === "count" ? 1 : 3;
    const bytes = mode === "bytes" ? 7 : 16;
    const bus = local({ n: Number }, { count, bytes, ageMs: 4 });
    const noisy = faults(bus.source, { seed: 0, delay: 1, delayMs: 5 });
    const live = createClient({ bus: noisy.source }, time);
    const seen: number[] = [];
    live.events.bus.n.on((n) => seen.push(n));
    bus.raw("n", 1, 4);
    expect(time.errors).toEqual([]);
    bus.raw("n", 2, 4);
    if (mode !== "count" && mode !== "bytes") expect(time.errors).toEqual([]);
    if (mode === "oversized") {
      live.pause();
      live.resume();
      bus.raw("n", 3, bytes + 1);
    }
    if (mode === "age") time.clock.advance(4);
    if (mode === "late") {
      time.clock.jump(10);
      time.clock.advance(0);
    }
    expect(time.errors.map((p) => p.code)).toEqual(["overflow"]);
    expect(live.events.bus.n.status.getSnapshot().freshness).toBe("stale");
    expect(seen).toEqual([]);
    live.end();
    expect(time.clock.pending()).toBe(0);
  }
});

test("each delay releases its bytes and an unmeasured object costs 1024 bytes", () => {
  const time = setup();
  const bus = local({ item: (n) => ({ id: Number(n) }) }, { count: 3, bytes: 1024, ageMs: 100 });
  const noisy = faults(bus.source, { seed: 7, delay: 1 });
  const live = createClient({ bus: noisy.source }, time);
  const seen: number[] = [];
  live.events.bus.item.on(({ id }) => seen.push(id));
  for (const id of [1, 2]) {
    bus.emit("item", { id }, 1024);
    time.clock.advance(25);
  }
  expect(seen).toEqual([1, 2]);
  bus.emit("item", { id: 3 });
  expect(time.errors).toEqual([]);
  bus.emit("item", { id: 4 }, 1);
  expect(time.errors.map(({ code }) => code)).toEqual(["overflow"]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("ending during size estimation leaves no delayed input behind", () => {
  const time = setup();
  const wire = testSource({ n: Number });
  const noisy = faults(wire.source, { seed: 1, delay: 1 });
  const live = createClient({ feed: noisy.source }, time);
  live.events.feed.n.on(() => {});
  wire.at(0).open();
  wire.raw(
    "n",
    new Proxy(
      {},
      {
        has() {
          live.end();
          return false;
        },
      },
    ),
  );
  expect(live.events.feed.n.status.getSnapshot().phase).toBe("ended");
  expect(time.clock.pending()).toBe(0);
});

test("a swap checks its held input's age again after the other listener runs", () => {
  const time = setup();
  const bus = local({ n: Number }, { count: 2, bytes: 2048, ageMs: 10 });
  const noisy = faults(bus.source, { seed: 1, reorder: 1, delayMs: 5 });
  const live = createClient({ bus: noisy.source }, time);
  const seen: number[] = [];
  live.events.bus.n.on((n) => {
    seen.push(n);
    time.clock.jump(10);
  });
  bus.raw("n", 1);
  bus.raw("n", 2);
  expect(seen).toEqual([2]);
  expect(time.errors.map(({ code }) => code)).toEqual(["overflow"]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a wrapper preserves local input claims and distinguishes raw from decoded values", () => {
  const time = setup();
  const bus = local({ n: (raw) => Number(raw) + 1 });
  const noisy = faults(bus.source, { seed: 7, repeat: 1 });
  const tape = record(noisy.source, { redact: (row) => row });
  const live = createClient({ bus: tape.source }, time);
  const seen: number[] = [];
  live.events.bus.n.on((n) => seen.push(n));
  bus.raw("n", 1);
  bus.emit("n", 3);
  expect(seen).toEqual([2, 2, 3, 3]);
  expect(tape.read().rows.map((row) => row.data)).toEqual([1, 1, 3, 3]);
  live.end();
  const next = createClient({ bus: bus.source }, time);
  expect(() => next.events.bus.n.on(() => {})).toThrow(/bus.n/);
  next.end();
});

test("a real WebSocket adapter preserves the deadline of a delayed early message", () => {
  const time = setup();
  const { make, sockets } = network();
  const feed = webSocket(
    "wss://example.org",
    { n: Number },
    {
      make,
      limits: { count: 10, bytes: 1024, ageMs: 5 },
      protocol: {
        waitForReady: true,
        read: (data) => (data === "ready" ? { type: "ready" } : { event: "n", data }),
      },
    },
  );
  const noisy = faults(feed, { seed: 7, delay: 1, delayMs: 4 });
  const live = createClient({ feed: noisy.source }, time);
  const seen: number[] = [];
  live.events.feed.n.on((n) => seen.push(n));
  const socket = sockets[0]!;
  socket.open();
  socket.message("1");
  time.clock.advance(2);
  socket.message("ready");
  time.clock.advance(3);
  expect(seen).toEqual([]);
  expect(time.errors.map((p) => p.code)).toEqual(["overflow"]);
  expect(socket.closes).toBe(1);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a store sample can be recorded before the fault plan drops it", () => {
  const time = setup();
  const store = fromStore({ getSnapshot: () => 1, subscribe: () => () => {} });
  const tape = record(store, { redact: (row) => row });
  const noisy = faults(tape.source, { seed: 1, drop: 1 });
  const live = createClient({ feed: noisy.source }, time);
  const seen: number[] = [];
  live.events.feed.update.on((n) => seen.push(n));
  live.end();
  expect(tape.read().rows).toEqual([{ ms: 0, event: "update", data: 1 }]);
  expect(noisy.read()).toEqual([{ n: 1, event: "update", action: "drop" }]);
  expect(seen).toEqual([]);
  expect(time.clock.pending()).toBe(0);
});

test("a corrupt store sample reports a decode failure instead of publishing the value", () => {
  const time = setup();
  const feed = fromStore(
    { getSnapshot: () => 1, subscribe: () => () => {} },
    { current: () => true },
  );
  const noisy = faults(feed, { seed: 7, corrupt: 1 });
  const live = createClient({ feed: noisy.source }, time);
  const { update } = live.events.feed;
  const seen: number[] = [];
  update.on((n) => seen.push(n));
  expect(time.errors.map(({ code }) => code)).toEqual(["decode"]);
  expect(seen).toEqual([]);
  expect(update.value.getSnapshot()).toBeUndefined();
  expect(update.status.getSnapshot().freshness).toBe("stale");
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a repeated store read cannot restore a value dropped by the plan", () => {
  const time = setup();
  let notify = () => {};
  const feed = fromStore(
    {
      getSnapshot: () => 1,
      subscribe: (fn) => {
        notify = fn;
        return () => {};
      },
    },
    { current: () => true },
  );
  const noisy = faults(feed, { seed: 9, drop: 1 });
  const live = createClient({ feed: noisy.source }, time);
  const { update } = live.events.feed;
  update.on(() => {});
  notify();
  expect(update.value.getSnapshot()).toBeUndefined();
  expect(update.status.getSnapshot().freshness).not.toBe("current");
  live.end();
});

test("nested timer advances cannot skip a delayed store callback", () => {
  const time = setup();
  let notify = () => {};
  let level = 1;
  const feed = fromStore({
    getSnapshot: () => level,
    subscribe(fn) {
      notify = fn;
      return () => {};
    },
  });
  const noisy = faults(feed, { seed: 0, delay: 1, delayMs: 5 });
  const live = createClient({ feed: noisy.source }, time);
  const seen: number[] = [];
  live.events.feed.update.on((n) => {
    seen.push(n);
    if (n === 1) time.clock.advance(1);
  });
  time.clock.advance(1);
  level++;
  notify();
  time.clock.advance(5);
  expect(seen).toEqual([1, 2]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a delayed store value takes the newest proof for that same sample", () => {
  const time = setup();
  let notify = () => {};
  let healthy = false;
  const feed = fromStore(
    {
      getSnapshot: () => 10,
      subscribe(fn) {
        notify = fn;
        return () => {};
      },
    },
    { current: () => healthy },
  );
  const noisy = faults(feed, { seed: 5, delay: 1, delayMs: 5 });
  const live = createClient({ feed: noisy.source }, time);
  const { update } = live.events.feed;
  const seen: number[] = [];
  update.on((value) => seen.push(value));
  healthy = true;
  notify();
  expect(update.status.getSnapshot().freshness).not.toBe("current");
  time.clock.advance(5);
  expect(seen).toEqual([10]);
  expect(update.status.getSnapshot().freshness).toBe("current");
  expect(noisy.read()).toHaveLength(1);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a store can lose or delay changes without restoring proof on an older sample", () => {
  const time = setup();
  let notify = () => {};
  let value = 1;
  const feed = fromStore(
    {
      getSnapshot: () => value,
      subscribe: (fn) => {
        notify = fn;
        return () => {};
      },
    },
    { current: () => true },
  );
  const noisy = faults(feed, { seed: 9, reorder: 1, delayMs: 10 });
  const live = createClient({ feed: noisy.source }, time);
  const { update } = live.events.feed;
  const seen: number[] = [];
  update.on((n) => seen.push(n));
  value++;
  notify();
  expect(seen).toEqual([2, 1]);
  expect(update.status.getSnapshot().freshness).toBe("stale");
  value++;
  notify();
  time.clock.advance(10);
  expect(seen).toEqual([2, 1, 3]);
  expect(update.status.getSnapshot().freshness).toBe("current");
  live.end();
  expect(time.clock.pending()).toBe(0);
});
