import { test, expect } from "bun:test";
import { createClient, keyed, latest, sampled, source, type Adapter, type Sink } from "eventradio";
import { local } from "eventradio/local";
import { fakeClock, testSource } from "eventradio/testing";
import { setup } from "./helper.js";

test("rendering and passive watches do not claim a producer, open, draw or read the clock", () => {
  const clock = fakeClock();
  const time = {
    ...clock,
    now: (): number => {
      throw new Error("Read the clock during render.");
    },
  };
  const wire = testSource({ price: keyed(Number) });
  const sources = { market: wire.source };
  const abandoned = createClient(sources, { clock: time });
  const { price } = abandoned.events.market;
  const first = price("X").status.getSnapshot();
  expect(price("X").status.getSnapshot()).toBe(first);
  expect(first).toEqual({ phase: "idle", ready: 0, losses: 0, freshness: "unknown" });
  expect(abandoned.status.market.getSnapshot()).toBe(abandoned.status.market.getSnapshot());
  expect(sampled(price("X"), 10).getSnapshot()).toBeUndefined();
  abandoned.status.market.subscribe(() => {});
  const observe = createClient(sources, { clock });
  observe.events.market.price("X").status.subscribe(() => {});
  expect(clock.pending()).toBe(0);
  expect(clock.draws()).toBe(0);
  expect(wire.starts).toBe(0);
  const live = createClient(sources, { clock });
  live.pause();
  live.pause();
  const current = live.events.market.price("X");
  current.on(() => {});
  expect(() => observe.events.market.price("X").on(() => {})).toThrow(/session/);
  expect(wire.starts).toBe(0);
  abandoned.end();
  observe.end();
  live.resume();
  live.resume();
  expect(wire.starts).toBe(1);
  wire.at(0).open();
  wire.emit("price", ["X"], 1);
  expect(current.value.getSnapshot()).toBe(1);
  live.end();
  expect(() =>
    createClient(sources, { clock })
      .events.market.price("Y")
      .on(() => {}),
  ).toThrow();
  expect(clock.pending()).toBe(0);
});

test("a local input belongs to one session through idle and cannot cross an account switch", () => {
  const options = setup();
  const a = local({ value: Number });
  const first = createClient({ bus: a.source }, options);
  const log: number[] = [];
  const stop = first.events.bus.value.on((n) => log.push(n));
  a.emit("value", 1);
  stop();
  options.clock.advance(100);
  const other = createClient({ bus: a.source }, options);
  expect(() => other.events.bus.value.on(() => {})).toThrow();
  first.events.bus.value.on((n) => log.push(n));
  a.emit("value", 2);
  first.end();
  expect(() => other.events.bus.value.value.subscribe(() => {})).toThrow();
  other.end();
  const b = local({ value: Number });
  const second = createClient({ bus: b.source }, options);
  second.events.bus.value.on((n) => log.push(n));
  a.emit("value", 3);
  b.emit("value", 4);
  expect(log).toEqual([1, 2, 4]);
  second.end();
});

test("pause fences all sources before the first abort handler, then resumes only demand", () => {
  const options = setup();
  const a = testSource({ n: Number }),
    b = testSource({ n: latest(Number) });
  const live = createClient({ a: a.source, b: b.source }, options);
  const log: number[] = [];
  const stop = live.events.a.n.on((n) => log.push(n));
  live.events.b.n.on((n) => log.push(n));
  a.at(0).open();
  b.at(0).open();
  b.emit("n", 1);
  a.at(0).joins[0]!.signal.addEventListener("abort", () => b.emit("n", 2));
  live.pause();
  stop();
  expect(live.events.b.n.status.getSnapshot().freshness).toBe("stale");
  expect(options.clock.pending()).toBe(0);
  live.resume();
  b.at(1).open();
  b.at(0).joins[0]!.receive(3);
  b.at(0).fail("refused");
  b.emit("n", 4);
  expect(log).toEqual([1, 4]);
  expect(a.starts).toBe(1);
  expect(options.errors).toEqual([]);
  live.end();
});

test("ending inside a handler erases every snapshot before abort and cuts off the walk", () => {
  const options = setup();
  const wire = testSource({ n: Number });
  const live = createClient({ wire: wire.source }, options);
  const { n } = live.events.wire;
  const log: unknown[] = [];
  const stop = n.on(() => {
    wire.emit("n", 2);
    live.end();
  });
  n.on((value) => log.push(value));
  n.value.subscribe(() => log.push("value"));
  wire.at(0).open();
  n.status.subscribe(() => log.push("status"));
  live.status.wire.subscribe(() => log.push("connection"));
  live.signal.addEventListener("abort", () => {
    log.push(
      n.value.getSnapshot(),
      n.status.getSnapshot().phase,
      live.status.wire.getSnapshot().phase,
    );
    wire.at(0).joins[0]!.receive(3);
  });
  wire.emit("n", 1);
  stop();
  live.resume();
  live.end();
  n.on(() => log.push("late"));
  wire.at(0).open();
  wire.at(0).fail("retry");
  expect(log).toEqual([undefined, "ended", "ended"]);
  expect(wire.at(0).leaves).toBe(1);
  expect(wire.at(0).stops).toBe(1);
  expect(options.errors).toEqual([]);
  expect(options.clock.pending()).toBe(0);
});

test("synchronous end during join runs a release that arrives after stop", () => {
  const options = setup();
  const log: string[] = [];
  const spec = source(
    {
      owner: "owned",
      create: () => (a) => ({
        start() {
          a.ready((sink) => {
            sink.joined();
            sink.receive(1);
            return () => log.push("leave");
          });
        },
        stop() {
          log.push("stop");
        },
      }),
    },
    { n: Number },
  );
  const live = createClient({ spec }, options);
  live.events.spec.n.on(live.end);
  expect(log).toEqual(["stop", "leave"]);
  expect(options.clock.pending()).toBe(0);
});

test("a borrowed client has no opening or silence timeout and keeps one attachment across down", () => {
  const options = setup();
  const wire = testSource({ tick: Number }, { owner: "borrowed", policy: { silenceMs: 10 } });
  const live = createClient({ wire: wire.source }, options);
  const log: number[] = [];
  live.events.wire.tick.on((n) => log.push(n));
  const peer = wire.at(0);
  expect(live.status.wire.getSnapshot().phase).toBe("offline");
  expect(options.clock.pending()).toBe(0);
  peer.open();
  wire.emit("tick", 1);
  options.clock.advance(100000);
  peer.down();
  peer.down();
  expect(peer.stops).toBe(0);
  expect(live.status.wire.getSnapshot().phase).toBe("offline");
  expect(options.clock.pending()).toBe(0);
  peer.open();
  peer.joins[0]!.receive(2);
  wire.emit("tick", 3);
  expect(log).toEqual([1, 3]);
  expect(live.events.wire.tick.status.getSnapshot()).toMatchObject({ ready: 2, losses: 1 });
  expect(wire.starts).toBe(1);
  live.end();
  expect(peer.stops).toBe(1);
  expect(peer.leaves).toBe(2);
});

test("the same ordinary description creates separate state for each name and session", () => {
  const options = setup();
  const joins: Sink[] = [];
  let creates = 0;
  const adapter: Adapter = {
    owner: "borrowed",
    create() {
      creates++;
      return (attempt) => ({
        start() {
          attempt.ready((sink) => {
            joins.push(sink);
            sink.joined();
            return () => {};
          });
        },
        stop() {},
      });
    },
  };
  const feed = source(adapter, { n: Number });
  const first = createClient({ one: feed, two: feed }, options);
  const second = createClient({ one: feed }, options);
  const log: string[] = [];
  first.events.one.n.on(() => log.push("one"));
  first.events.two.n.on(() => log.push("two"));
  first.pause();
  first.resume();
  first.end();
  second.events.one.n.on(() => log.push("other"));
  for (const sink of joins) sink.receive(1);
  expect(creates).toBe(3);
  expect(log).toEqual(["other"]);
  expect(joins[0]?.id).not.toBe(joins[1]?.id);
  second.end();
});

test("a new interval cannot overwrite the event being delivered by an old one", () => {
  const options = setup();
  const bus = local({ n: Number });
  const client = createClient({ bus: bus.source }, options);
  const log: number[] = [];
  client.events.bus.n.on((n) => {
    if (n !== 1 || log.length) return;
    log.push(0);
    client.pause();
    client.resume();
    bus.emit("n", 2);
  });
  client.events.bus.n.on((n) => log.push(n));
  bus.emit("n", 1);
  options.clock.advance(0);
  expect(log).toEqual([0, 1, 2]);
  client.end();
});

test("completion and unsupported sources end all names, with no retry or false refusal", () => {
  for (const reason of ["complete", "unsupported"] as const) {
    const options = setup();
    const wire = testSource({ n: Number, other: Number });
    const client = createClient({ meter: wire.source }, options);
    client.events.meter.n.on(() => {});
    wire.at(0).fail(reason);
    client.events.meter.other.on(() => {});
    client.pause();
    client.resume();
    expect(client.events.meter.other.status.getSnapshot().phase).toBe("ended");
    expect(wire.starts).toBe(1);
    expect(options.errors.map((p) => p.code)).toEqual(reason === "complete" ? [] : ["unsupported"]);
    client.end();
  }
});

test("a source claim error identifies the source and event of the attempted subscription", () => {
  const input = local({ quote: Number });
  const options = setup();
  const client = createClient({ market: input.source }, options);
  const next = createClient({ prices: input.source }, options);
  client.events.market.quote.on(() => {});
  client.end();
  try {
    expect(() => next.events.prices.quote.on(() => {})).toThrow(/prices\.quote/);
  } finally {
    next.end();
  }
});
