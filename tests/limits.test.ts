import { expect, test } from "bun:test";
import { createClient, latest, source, type Adapter, type Events, type Source } from "eventradio";
import { local } from "eventradio/local";
import { testSource } from "eventradio/testing";
import { projection, type Writer } from "../src/rules.js";
import { setup } from "./helper.js";

const limits = { count: 3, bytes: 6, ageMs: 5 };

test("a reentrant delivery charges the in-flight head and drains in arrival order", () => {
  const options = setup();
  const input = local({ n: Number }, limits);
  const live = createClient({ bus: input.source }, options);
  const { n } = live.events.bus;
  const log: number[] = [];
  n.on((value) => {
    if (value === 1) {
      input.emit("n", 2, 2);
      input.emit("n", 3, 2);
    }
    if (value === 4) {
      input.emit("n", 5, 2);
      input.emit("n", 6, 3);
    }
    log.push(value);
  });
  input.emit("n", 1, 2);
  expect(log).toEqual([1, 2, 3]);
  input.emit("n", 4, 2);
  expect(log).toEqual([1, 2, 3, 4]);
  expect(options.errors.map((p) => p.code)).toEqual(["overflow"]);
  expect(n.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  options.clock.advance(125);
  input.emit("n", 7, 6);
  expect(log.at(-1)).toBe(7);
  live.end();
});

test("the work bound stops a chain that never queues more than one item", () => {
  const options = setup();
  const input = local({ n: Number }, limits);
  const live = createClient({ bus: input.source }, options);
  const log: number[] = [];
  live.events.bus.n.on((n) => {
    log.push(n);
    if (n < 10) input.emit("n", n + 1, 1);
  });
  input.emit("n", 1, 1);
  expect(log).toEqual([1, 2, 3]);
  expect(options.errors.map((p) => p.code)).toEqual(["overflow"]);
  live.end();
});

test("a long drain yields to the clock and drops the continuation after end", () => {
  const options = setup();
  const input = local({ n: Number });
  const live = createClient({ bus: input.source }, options);
  const log: number[] = [];
  live.events.bus.n.on((n) => {
    log.push(n);
    if (n < 130) input.emit("n", n + 1);
  });
  input.emit("n", 1);
  expect(log).toHaveLength(128);
  expect(options.clock.pending()).toBe(1);
  options.clock.advance(0);
  expect(log).toHaveLength(130);
  input.emit("n", 1);
  live.end();
  expect(options.clock.pending()).toBe(0);
  expect(options.errors).toEqual([]);
});

test("the age deadline applies before a queued input can reach the decoder", () => {
  const options = setup();
  let checks = 0;
  const input = local(
    {
      n: (raw: unknown) => {
        checks++;
        return Number(raw);
      },
    },
    limits,
  );
  const live = createClient({ bus: input.source }, options);
  const log: number[] = [];
  live.events.bus.n.on((n) => {
    log.push(n);
    if (n === 1) {
      input.raw("n", "2", 1);
      options.clock.jump(5);
    }
  });
  input.emit("n", 1, 1);
  expect(log).toEqual([1]);
  expect(checks).toBe(0);
  expect(options.errors.map((p) => p.code)).toEqual(["overflow"]);
  live.end();
});

test("default charges distinguish text, binary and other values and reject unsafe sizes", () => {
  const options = setup();
  const input = local({ note: String }, limits);
  const live = createClient({ input: input.source }, options);
  const log: string[] = [];
  live.events.input.note.on((n) => log.push(n));
  input.emit("note", "ab");
  input.raw("note", new Uint8Array(6));
  input.raw("note", new ArrayBuffer(6));
  for (const raw of ["abc", new Uint8Array(7), {}, new ArrayBuffer(7)]) {
    input.raw("note", raw);
    options.clock.advance(30000);
  }
  for (const bytes of [0, NaN, -1, 1.2, 7, Number.MAX_SAFE_INTEGER + 1]) {
    input.emit("note", "a", bytes);
    options.clock.advance(30000);
  }
  expect(log).toHaveLength(3);
  expect(options.errors.map((p) => p.code)).toEqual(Array.from({ length: 10 }, () => "overflow"));
  live.end();
});

test("a short view is charged for its visible bytes", () => {
  const options = setup();
  const input = local({ note: () => 1 }, limits);
  const live = createClient({ input: input.source }, options);
  const seen: number[] = [];
  live.events.input.note.on((n) => seen.push(n));
  input.raw("note", new DataView(new ArrayBuffer(12), 6));
  input.raw("note", new Uint8Array(12).subarray(6));
  expect(seen).toEqual([1, 1]);
  expect(options.errors).toEqual([]);
  live.end();
});

for (const ending of [true, false]) {
  test(`input is not inspected during ${ending ? "session abort" : "pause cleanup"}`, () => {
    const first = testSource({ n: Number });
    const bus = local({ n: Number });
    const live = createClient({ first: first.source, bus: bus.source }, setup());
    live.events.first.n.on(() => {});
    first.at(0).open();
    live.events.bus.n.on(() => {});
    let inspected = false;
    const data = new Proxy(
      {},
      {
        has() {
          inspected = true;
          return false;
        },
      },
    );
    const signal = ending ? live.signal : first.at(0).joins[0]!.signal;
    signal.addEventListener("abort", () => bus.raw("n", data));
    if (!ending) live.pause();
    live.end();
    expect(inspected).toBe(false);
  });
}

test("ending while checking the input size stops even the decoder", () => {
  let checks = 0;
  const input = local({ n: () => ++checks });
  const live = createClient({ feed: input.source }, setup());
  live.events.feed.n.on(() => {});
  input.raw(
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
  expect(checks).toBe(0);
});

test("a late sink ignores input even if inspecting its size would throw", () => {
  const options = setup();
  const wire = testSource({ n: Number });
  const live = createClient({ feed: wire.source }, options);
  live.events.feed.n.on(() => {});
  wire.at(0).open();
  const old = wire.at(0).joins[0]!;
  live.end();
  let inspected = false;
  const input = new Proxy(
    {},
    {
      has() {
        inspected = true;
        throw new Error("Retired input.");
      },
    },
  );
  expect(() => old.receive(input)).not.toThrow();
  expect(inspected).toBe(false);
});

test("a promise or an absent decoder result breaks coverage and reports once", async () => {
  const options = setup();
  const result = Promise.reject(new Error("async"));
  const wire = testSource({ sample: (raw: unknown): unknown => raw });
  const live = createClient({ wire: wire.source }, options);
  const log: unknown[] = [];
  live.events.wire.sample.on((value) => log.push(value));
  wire.at(0).open();
  wire.raw("sample", result);
  await result.catch(() => {});
  expect(options.errors[0]?.message).toContain("synchronous");
  options.clock.advance(125);
  wire.raw("sample", undefined);
  expect(log).toEqual([]);
  expect(options.errors.map((p) => p.code)).toEqual(["decode", "decode"]);
  live.end();
});

test("early data is a loss, not an implicit answer to a join", () => {
  const options = setup();
  const wire = testSource({ n: Number }, { holdAck: true, owner: "borrowed" });
  const live = createClient({ feed: wire.source }, options);
  const { n } = live.events.feed;
  n.on(() => {});
  wire.at(0).open();
  wire.emit("n", 1);
  expect(n.value.getSnapshot()).toBeUndefined();
  expect(n.status.getSnapshot()).toMatchObject({ losses: 1, ready: 0 });
  expect(options.errors[0]?.code).toBe("loss");
  options.clock.advance(125);
  expect(wire.at(0).joins).toHaveLength(2);
  wire.at(0).joins[1]!.joined();
  wire.emit("n", 2);
  expect(n.value.getSnapshot()).toBe(2);
  live.end();
});

test("overflow before ready marks all wanted channels stale without a join", () => {
  const options = setup();
  const wire = testSource({ n: latest(Number), m: Number });
  const live = createClient({ wire: wire.source }, options);
  const { n, m } = live.events.wire;
  n.on(() => {});
  m.on(() => {});
  wire.at(0).fail("overflow");
  for (const channel of [n, m])
    expect(channel.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1, ready: 0 });
  expect(options.errors).toHaveLength(1);
  live.end();
});

test("a projection can hold an input, replace state without an event, and lose authority", () => {
  const options = setup();
  const writers: Writer[] = [];
  const plan = projection<number, string>({
    decode: Number,
    "eventradio.v1.project": () => ({
      joined(writer) {
        writers.push(writer);
      },
      input(value, writer) {
        if (value !== 0) writer.publish(String(value), "current", value);
      },
    }),
  });
  const wire = testSource({ n: plan });
  const live = createClient({ feed: wire.source }, options);
  const { n } = live.events.feed;
  const log: number[] = [];
  n.on((value) => log.push(value));
  wire.at(0).open();
  wire.emit("n", 0);
  const first = writers[0]!;
  first.run(() => first.publish("seed", "stale"));
  expect(n.value.getSnapshot()).toBe("seed");
  expect(log).toEqual([]);
  wire.emit("n", 1);
  expect(log).toEqual([1]);
  first.run(() => {
    options.clock.jump(5000);
    first.publish("expired", "current", 2);
  });
  expect(first.signal.aborted).toBe(true);
  options.clock.advance(125);
  first.publish("late", "current", 9);
  first.lost();
  expect(n.value.getSnapshot()).toBe("1");
  expect(writers).toHaveLength(2);
  expect(options.errors.map((p) => p.code)).toEqual(["overflow"]);
  live.end();
});

test("a projection can withdraw proof during a hold without replaying a change or losing its value", () => {
  const time = setup();
  let invalidate: () => void;
  let current: Writer;
  const reading = projection<number, number>({
    decode: Number,
    "eventradio.v1.project"() {
      return {
        joined(writer, stale) {
          current = writer;
          invalidate = stale;
        },
        input(value, writer) {
          writer.publish(value, "current", value);
        },
      };
    },
  });
  const input = local({ reading });
  const live = createClient({ input: input.source }, time);
  const channel = live.events.input.reading;
  const events: number[] = [];
  const stop = channel.on((n) => events.push(n));
  input.emit("reading", 1);
  stop();
  const old = current!;
  const changes: string[] = [];
  channel.status.subscribe(() => changes.push(channel.status.getSnapshot().freshness));
  invalidate!();
  invalidate!();
  expect(changes).toEqual(["stale"]);
  expect(channel.status.getSnapshot().losses).toBe(0);
  expect(channel.value.getSnapshot()).toBe(1);
  channel.on((n) => events.push(n));
  old.lost("overflow");
  current!.publish(1, "current");
  expect(events).toEqual([1]);
  expect(changes).toEqual(["stale", "current"]);
  const retired = invalidate!;
  const error = new Error("Sample too large.");
  current!.lost("overflow", error);
  expect(time.errors).toMatchObject([{ code: "overflow", event: "reading", cause: error }]);
  expect(channel.status.getSnapshot().losses).toBe(1);
  time.clock.advance(125);
  input.emit("reading", 2);
  retired();
  expect(channel.status.getSnapshot().freshness).toBe("current");
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("configuration rejects invalid ranges, accessors and incompatible descriptors before opening", () => {
  const adapter: Adapter = { owner: "owned", create: () => () => ({ start() {}, stop() {} }) };
  for (const policy of [
    { keepMs: -1 },
    { maxKeys: 0 },
    { joinTimeoutMs: 0 },
    { limits: { ...limits, bytes: 0 } },
    { retryMaxMs: 100 },
    { silenceMs: Infinity },
  ]) {
    expect(() => createClient({ feed: source(adapter, { n: Number }, policy) })).toThrow(
      RangeError,
    );
  }
  let reads = 0;
  expect(() =>
    createClient({
      feed: source(adapter, {
        get n() {
          reads++;
          return Number;
        },
      }),
    }),
  ).toThrow();
  expect(reads).toBe(0);
  const fake: Source<Events> = { "eventradio.v1.source": { n: Number } };
  expect(() => createClient({ fake })).toThrow(/compatible/);
  expect(() =>
    // @ts-expect-error An object with a made-up tuple is not a projection.
    createClient({ feed: source(adapter, { n: { "eventradio.v1.projection": [1, 1] } }) }),
  ).toThrow(/compatible/);
  expect(() => createClient({ "": source(adapter, { n: Number }) })).toThrow();
  const live = createClient({ ["__proto__"]: source(adapter, { ["__proto__"]: Number }) });
  expect(Object.getPrototypeOf(live.events)).toBeNull();
  expect(Object.getPrototypeOf(live.events.__proto__)).toBeNull();
  live.end();
});

test("a replacement that expires during its proof check cannot publish current", () => {
  const options = setup();
  const input = local(
    {
      n: latest(Number, () => {
        options.clock.jump(5);
        return true;
      }),
    },
    limits,
  );
  const live = createClient({ bus: input.source }, options);
  const { n } = live.events.bus;
  n.on(() => {});
  input.emit("n", 1, 1);
  expect(n.value.getSnapshot()).toBeUndefined();
  expect(n.status.getSnapshot().freshness).toBe("stale");
  expect(options.errors.map((p) => p.code)).toEqual(["overflow"]);
  live.end();
});
