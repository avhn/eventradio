import { expect, test } from "bun:test";
import { createClient, keyed, latest, sampled } from "eventradio";
import { local } from "eventradio/local";
import { testSource } from "eventradio/testing";
import { setup } from "./helper.js";

test("two registrations and a value reader acquire once, but every stop removes just its own slot", () => {
  const options = setup();
  const wire = testSource({ price: keyed(Number) });
  const live = createClient({ market: wire.source }, options);
  const { price } = live.events.market;
  const a = price(""),
    b = price("");
  const log: number[] = [];
  const handle = (n: number) => log.push(n);
  const off = a.on(handle),
    again = b.on(handle);
  const read = b.value.subscribe(() => log.push(-Number(a.value.getSnapshot())));
  wire.at(0).open();
  expect(wire.at(0).joins).toHaveLength(1);
  expect(wire.at(0).joins[0]?.key).toBe("");
  wire.emit("price", [""], 1);
  off();
  off();
  wire.emit("price", [""], 1);
  again();
  wire.emit("price", [""], 2);
  expect(log).toEqual([1, 1, -1, 1, -2]);
  expect(a.status.getSnapshot().freshness).toBe("unknown");
  read();
  options.clock.advance(100);
  expect(wire.at(0).leaves).toBe(1);
  expect(wire.at(0).stops).toBe(1);
  expect(a.value.getSnapshot()).toBeUndefined();
  live.end();
});

for (const ms of [99, 100, 101]) {
  test(`remount after a ${ms} ms jump checks the hold even before the timer runs`, () => {
    const options = setup();
    let decodes = 0;
    const wire = testSource({
      tick: latest((raw: unknown) => {
        decodes++;
        return Number(raw);
      }),
    });
    const live = createClient({ market: wire.source }, options);
    const { tick } = live.events.market;
    const stop = tick.on(() => {});
    wire.at(0).open();
    wire.raw("tick", 1);
    stop();
    wire.raw("tick", 2);
    wire.raw("tick", 3);
    expect(decodes).toBe(1);
    expect(tick.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
    options.clock.jump(ms);
    const log: number[] = [];
    tick.on((n) => log.push(n));
    expect(wire.starts).toBe(ms < 100 ? 1 : 2);
    expect(tick.value.getSnapshot()).toBe(ms < 100 ? 1 : undefined);
    if (ms >= 100) wire.at(1).open();
    wire.raw("tick", "4");
    expect(log).toEqual([4]);
    expect(tick.status.getSnapshot().freshness).toBe("current");
    live.end();
    expect(options.clock.pending()).toBe(0);
  });
}

test("a hold cannot start a connection, even after a drop or a pause", () => {
  const options = setup();
  const wire = testSource({ tick: Number }, { policy: { keepMs: 1000 } });
  const live = createClient({ market: wire.source }, options);
  const stop = live.events.market.tick.on(() => {});
  wire.at(0).open();
  stop();
  wire.at(0).down();
  live.pause();
  live.resume();
  options.clock.advance(1000);
  expect(wire.starts).toBe(1);
  expect(live.status.market.getSnapshot().phase).toBe("idle");
  expect(options.clock.pending()).toBe(0);
  live.end();
});

test("a refused key stays refused across remounts and only counts against its own source", () => {
  const options = setup();
  const wire = testSource({ item: keyed(Number) }, { holdAck: true, policy: { maxKeys: 2 } });
  const live = createClient({ desk: wire.source }, options);
  const { item } = live.events.desk;
  const log: number[] = [];
  const a = item("A").on((n) => log.push(n));
  const b = item("B").on((n) => log.push(n));
  const peer = wire.at(0);
  peer.open();
  peer.joins[0]!.refuse();
  peer.joins[0]!.joined();
  peer.joins[1]!.joined();
  a();
  item("A").on((n) => log.push(n));
  wire.emit("item", ["A"], 1);
  wire.emit("item", ["B"], 2);
  expect(log).toEqual([2]);
  expect(peer.joins).toHaveLength(2);
  expect(item("A").status.getSnapshot().phase).toBe("refused");
  expect(() => item("C").on(() => {})).toThrow(/maxKeys/);
  b();
  options.clock.advance(100);
  const watch = item("C").status.subscribe(() => {});
  expect(() => item("B").status.subscribe(() => {})).toThrow(/maxKeys/);
  watch();
  item("B").on(() => {});
  wire.at(1).open();
  peer.joins[1]!.receive(3);
  expect(item("B").value.getSnapshot()).toBeUndefined();
  expect(options.errors.map((p) => p.code)).toEqual(["refused", "overflow", "overflow"]);
  live.end();
});

test("a new ready is not proof, and neither a repeated sample nor another channel changes status", () => {
  const options = setup();
  const wire = testSource({ full: latest(Number, (n) => n >= 0), plain: Number });
  const live = createClient({ meter: wire.source }, options);
  const { full, plain } = live.events.meter;
  const log: string[] = [];
  full.on(() =>
    log.push(`event ${full.value.getSnapshot()} ${full.status.getSnapshot().freshness}`),
  );
  full.value.subscribe(() => log.push("value"));
  full.status.subscribe(() => log.push("health"));
  wire.at(0).open();
  log.length = 0;
  wire.emit("full", 1);
  const snapshot = full.status.getSnapshot();
  wire.emit("full", 1);
  plain.on(() => {});
  wire.emit("plain", 2);
  expect(log).toEqual(["event 1 current", "value", "health", "event 1 current"]);
  expect(full.status.getSnapshot()).toBe(snapshot);
  expect(plain.status.getSnapshot().ready).toBe(1);
  wire.at(0).down();
  options.clock.advance(125);
  wire.at(1).open();
  expect(full.status.getSnapshot()).toEqual({
    phase: "active",
    freshness: "stale",
    losses: 1,
    ready: 2,
  });
  expect(full.value.getSnapshot()).toBe(1);
  wire.emit("full", -1);
  wire.emit("plain", 2);
  expect(full.status.getSnapshot().freshness).toBe("stale");
  expect(plain.status.getSnapshot().freshness).toBe("unknown");
  wire.emit("full", 2);
  expect(full.status.getSnapshot().freshness).toBe("current");
  live.end();
});

test("a slow store shares the channel and shows the first value at once, then the newest one per interval", () => {
  const options = setup();
  const wire = testSource({ price: Number });
  const live = createClient({ meter: wire.source }, options);
  const { price } = live.events.meter;
  const slow = sampled(price, 200);
  const all: number[] = [],
    rendered: (number | undefined)[] = [];
  price.on((n) => all.push(n));
  const stop = slow.subscribe(() => rendered.push(slow.getSnapshot()));
  wire.at(0).open();
  for (let n = 1; n <= 20; n++) {
    wire.emit("price", n);
    options.clock.advance(10);
  }
  expect(all).toHaveLength(20);
  expect(rendered).toEqual([1, 20]);
  expect(wire.at(0).joins).toHaveLength(1);
  wire.emit("price", 21);
  stop();
  stop();
  expect(options.clock.pending()).toBe(0);
  slow.subscribe(() => rendered.push(slow.getSnapshot()));
  expect(slow.getSnapshot()).toBe(21);
  wire.emit("price", 22);
  live.end();
  expect(options.clock.pending()).toBe(0);
  expect(slow.getSnapshot()).toBeUndefined();
  expect(rendered).toEqual([1, 20, 22]);
});

test("maxKeys counts the same key once per event name on a source", () => {
  const options = setup();
  const wire = testSource({ bid: keyed(Number), ask: keyed(Number) }, { policy: { maxKeys: 1 } });
  const live = createClient({ prices: wire.source }, options);
  const { bid, ask } = live.events.prices;
  bid("NOVA").on(() => {});
  bid("NOVA").on(() => {});
  wire.at(0).open();
  expect(wire.at(0).joins).toHaveLength(1);
  expect(() => ask("NOVA").on(() => {})).toThrow(/maxKeys/);
  expect(options.errors).toMatchObject([{ code: "overflow", event: "ask" }]);
  live.end();
});

test("a trusted local value bypasses a transform, but both paths still use the projection", () => {
  const options = setup();
  let checks = 0;
  const input = local({
    n: latest((raw: unknown) => {
      checks++;
      return Number(raw) + 10;
    }),
  });
  const live = createClient({ input: input.source }, options);
  const { n } = live.events.input;
  const seen: number[] = [];
  input.raw("n", 1);
  n.on((value) => seen.push(value));
  input.emit("n", 4);
  input.raw("n", "5");
  expect(seen).toEqual([4, 15]);
  expect(n.status.getSnapshot().freshness).toBe("current");
  expect(checks).toBe(1);
  live.end();
});

test("a self-removing handler does not turn an accepted event into a loss", () => {
  const options = setup();
  const wire = testSource({ n: latest(Number) });
  const client = createClient({ feed: wire.source }, options);
  const { n } = client.events.feed;
  const stop = n.on(() => stop());
  wire.at(0).open();
  wire.emit("n", 1);
  expect(n.status.getSnapshot()).toMatchObject({ freshness: "current", losses: 0 });
  n.on(() => {});
  wire.at(0).joins[0]!.lost();
  wire.at(0).joins[0]!.lost();
  expect(n.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  expect(options.errors.map((error) => error.code)).toEqual(["loss"]);
  client.end();
});

test("a failed key admission does not claim a driver on behalf of a passive observer", () => {
  const options = setup();
  const wire = testSource({ n: keyed(Number) }, { policy: { maxKeys: 1 } });
  const view = createClient({ meter: wire.source }, options);
  view.events.meter.n("X").status.subscribe(() => {});
  expect(() => view.events.meter.n("Y").on(() => {})).toThrow(/meter.n/);
  const live = createClient({ meter: wire.source }, options);
  live.events.meter.n("Y").on(() => {});
  expect(wire.starts).toBe(1);
  view.end();
  live.end();
});

test("pausing cancels a sampled publication and resuming picks up the last accepted value", () => {
  const options = setup();
  const bus = local({ price: Number });
  const live = createClient({ bus: bus.source }, options);
  const slow = sampled(live.events.bus.price, 20);
  const seen: (number | undefined)[] = [];
  slow.subscribe(() => seen.push(slow.getSnapshot()));
  bus.emit("price", 1);
  bus.emit("price", 2);
  live.pause();
  expect(options.clock.pending()).toBe(0);
  options.clock.advance(5);
  expect(seen).toEqual([1]);
  live.resume();
  expect(seen).toEqual([1, 2]);
  options.clock.advance(20);
  expect(seen).toEqual([1, 2]);
  live.end();
});
