import { expect, test } from "bun:test";
import { createClient, keyed, latest, type Stop } from "eventradio";
import { local } from "eventradio/local";
import { fromStore } from "eventradio/store";
import { fakeClock, record, replay, testSource, type Recording } from "eventradio/testing";
import { repeatPrices } from "../examples/recipes/recording.js";
import { setup } from "./helper.js";

test("the recording recipe repeats the same redacted input from one seed", () => {
  expect(repeatPrices(7)).toEqual({
    seen: [
      { ms: 0, price: 23 },
      { ms: 0, price: 23 },
      { ms: 10, price: 24 },
    ],
    log: [{ n: 1, event: "quote", action: "repeat" }],
  });
});

test("normal timers run before simultaneous playbacks, which keep their own scheduling order", () => {
  const clock = fakeClock();
  const feed = replay({ version: 1, evicted: 0, rows: [{ ms: 5, event: "x", data: 1 }] });
  const live = createClient({ a: feed, b: feed }, { clock });
  const seen: string[] = [];
  live.events.a.input.on(() => seen.push("a"));
  live.events.b.input.on(() => seen.push("b"));
  clock.after(5, () => clock.after(0, () => seen.push("timer")));
  clock.advance(5);
  expect(seen).toEqual(["timer", "a", "b"]);
  live.end();
});

test("only the route and JSON returned by the redactor survive, even after mutation", () => {
  const clock = fakeClock([], 1000);
  const wire = testSource({ privateEvent: keyed(String) });
  const safe = { nested: [{ count: 1 }] };
  const tape = record(wire.source, {
    redact({ event, key, data }) {
      if (data === "skip") return;
      if (data === "fail") throw Error("private error");
      if (event === "privateEvent" && key === "private key")
        return { event: "count", key: "", data: safe, extra: "private extra" };
    },
  });
  const live = createClient({ feed: tape.source }, { clock });
  expect(tape.read()).toEqual({ version: 1, evicted: 0, rows: [] });
  expect(wire.starts).toBe(0);
  const seen: string[] = [];
  live.events.feed.privateEvent("private key").on((s) => seen.push(s));
  clock.advance(3);
  wire.at(0).open();
  for (const value of ["private data", "skip", "fail"])
    wire.emit("privateEvent", ["private key"], value);
  safe.nested[0]!.count++;
  expect(seen).toEqual(["private data", "skip", "fail"]);
  live.end();
  wire.at(0).joins[0]!.receive("late");
  const copy = tape.read();
  expect(JSON.stringify(copy)).not.toContain("private");
  expect(copy.rows).toEqual([{ ms: 3, event: "count", key: "", data: { nested: [{ count: 1 }] } }]);
  Object.assign(copy.rows[0]!.data as object, { nested: [] });
  expect(tape.read().rows[0]!.data).toEqual({ nested: [{ count: 1 }] });
  expect(clock.pending()).toBe(0);
});

test("omitting a key in the redactor removes it from the saved input", () => {
  const wire = testSource({ count: keyed(Number) });
  const tape = record(wire.source, { redact: ({ event, data }) => ({ event, data }) });
  const live = createClient({ feed: tape.source }, setup());
  live.events.feed.count("private room").on(() => {});
  wire.at(0).open();
  wire.raw("count", ["private room"], 7);
  live.end();
  const saved = tape.read();
  expect(saved.rows).toEqual([{ ms: 0, event: "count", data: 7 }]);
  expect("key" in saved.rows[0]!).toBe(false);
  expect(JSON.stringify(saved)).not.toContain("private room");
});

test("ending inside the redactor prevents the write, delivery and further redactor calls", () => {
  const wire = testSource({ n: Number });
  let calls = 0;
  const tape = record(wire.source, {
    redact(input) {
      calls++;
      live.end();
      return input;
    },
  });
  const clock = fakeClock();
  const live = createClient({ feed: tape.source }, { clock });
  const seen: number[] = [];
  live.events.feed.n.on((n) => seen.push(n));
  wire.at(0).open();
  const sink = wire.at(0).joins[0]!;
  sink.receive(1);
  sink.receive(2);
  expect(calls).toBe(1);
  expect(seen).toEqual([]);
  expect(tape.read()).toEqual({ version: 1, evicted: 0, rows: [] });
  expect(clock.pending()).toBe(0);
});

test("ending while inspecting redacted data cannot append to the finished recording", () => {
  const wire = testSource({ n: Number });
  const tape = record(wire.source, {
    redact({ event }) {
      const data = new Proxy(
        {},
        {
          ownKeys() {
            live.end();
            return [];
          },
        },
      );
      return { event, data };
    },
  });
  const live = createClient({ feed: tape.source }, setup());
  live.events.feed.n.on(() => {});
  wire.at(0).open();
  wire.emit("n", 1);
  expect(live.events.feed.n.status.getSnapshot().phase).toBe("ended");
  expect(tape.read()).toEqual({ version: 1, evicted: 0, rows: [] });
});

test("inputs nested in recording inspection keep their arrival times and order", () => {
  for (const gap of [0, 1]) {
    const clock = fakeClock();
    const wire = testSource({ n: Number });
    const tape = record(wire.source, {
      limits: { ageMs: 10 },
      redact({ event, data }) {
        if (data !== 1) return { event, data };
        return {
          event,
          data: new Proxy(
            { n: 1 },
            {
              ownKeys() {
                clock.advance(gap);
                wire.emit("n", 2);
                return ["n"];
              },
            },
          ),
        };
      },
    });
    const live = createClient({ feed: tape.source }, { clock });
    live.events.feed.n.on(() => {});
    wire.at(0).open();
    wire.emit("n", 1);
    live.end();
    expect(clock.pending()).toBe(0);
    const saved = tape.read();
    expect(saved.evicted).toBe(0);
    expect(saved.rows).toEqual([
      { ms: 0, event: "n", data: { n: 1 } },
      { ms: gap, event: "n", data: 2 },
    ]);
    expect(() => replay(saved)).not.toThrow();
    clock.advance(10 - gap);
    expect(tape.read().rows.map((row) => row.data)).toEqual(gap ? [2] : []);
  }
});

test("a nested input can evict the row still being redacted", () => {
  for (const rollback of [false, true]) {
    const clock = fakeClock();
    const wire = testSource({ n: Number });
    const tape = record(wire.source, {
      limits: { count: rollback ? 2 : 1 },
      redact(input) {
        if (input.data === 1) {
          if (rollback) clock.jump(-1);
          wire.emit("n", 2);
        }
        return input;
      },
    });
    const live = createClient({ feed: tape.source }, { clock });
    live.events.feed.n.on(() => {});
    wire.at(0).open();
    wire.emit("n", 1);
    live.end();
    expect(tape.read()).toEqual({ version: 1, evicted: 1, rows: [{ ms: 0, event: "n", data: 2 }] });
    expect(clock.pending()).toBe(0);
  }
});

test("a missing redactor fails closed and non-JSON input cannot trigger serialization hooks", () => {
  const bus = local({ n: () => 1 });
  // @ts-expect-error A recording always needs an explicit redactor.
  expect(() => record(bus.source, {})).toThrow(/redact/);
  const tape = record(bus.source, { redact: (row) => row });
  const live = createClient({ bus: tape.source }, setup());
  const seen: number[] = [];
  live.events.bus.n.on((n) => seen.push(n));
  let calls = 0;
  const cyclic: Record<string, unknown> = {};
  cyclic.self = cyclic;
  const nested = Array.from({ length: 64 }).reduce<unknown>((value) => [value], 0);
  const invalid = [
    cyclic,
    [nested],
    { date: new Date(0) },
    { sparse: new Array<number>(2) },
    7n,
    () => 1,
    undefined,
    NaN,
    { toJSON: () => calls++ },
    {
      get value() {
        return calls++;
      },
    },
  ];
  for (const value of invalid) bus.raw("n", value);
  expect(seen).toHaveLength(invalid.length);
  expect(calls).toBe(0);
  expect(tape.read()).toEqual({ version: 1, evicted: invalid.length, rows: [] });
  bus.raw("n", nested);
  expect(tape.read().rows).toEqual([{ ms: 0, event: "n", data: nested }]);
  live.end();
});

test("count, bytes, age and clock rollback bound a recording without arming a timer", () => {
  const bus = local({ n: String });
  const clock = fakeClock();
  const tape = record(bus.source, {
    redact: (row) => row,
    limits: { count: 2, bytes: 300, ageMs: 10 },
  });
  const live = createClient({ bus: tape.source }, { clock });
  live.events.bus.n.on(() => {});
  for (const n of [1, 2, 3]) bus.raw("n", n);
  expect(tape.read().rows.map((r) => r.data)).toEqual([2, 3]);
  expect(tape.read().evicted).toBe(1);
  bus.raw("n", "a".repeat(50));
  bus.raw("n", "b".repeat(400));
  expect(tape.read().rows.map((r) => r.data)).toEqual(["a".repeat(50)]);
  expect(tape.read().evicted).toBe(4);
  clock.jump(10);
  expect(tape.read()).toEqual({ version: 1, rows: [], evicted: 5 });
  bus.raw("n", 4);
  clock.jump(-1);
  expect(tape.read().rows).toHaveLength(0);
  expect(clock.pending()).toBe(0);
  live.end();
});

test("recording and playback enforce independent row and total byte limits", () => {
  const wire = testSource({ n: Number });
  const count = 8192;
  const bytes = 4 * 1024 * 1024;
  expect(() =>
    record(wire.source, { redact: (row) => row, limits: { count, bytes } }),
  ).not.toThrow();
  for (const limits of [{ count: 0 }, { count: count + 1 }, { bytes: bytes + 1 }]) {
    expect(() => record(wire.source, { redact: (row) => row, limits })).toThrow(RangeError);
  }

  const row = { ms: 0, event: "n", data: 1 };
  const rows = Array.from({ length: count }, () => row);
  const saved = { version: 1, evicted: 0, rows };
  expect(() => replay(saved)).not.toThrow();
  rows.push(row);
  expect(() => replay(saved)).toThrow(/recording/);

  // Each JSON code unit costs three bytes. One row fits, but two exceed 4 MiB.
  const large = { ...row, data: "x".repeat(700000) };
  expect(() => replay({ ...saved, rows: [large] })).not.toThrow();
  expect(() => replay({ ...saved, rows: [large, large] })).toThrow(/recording/);
});

test("a saved recording plays in arrival order on a different clock, with equal offsets and exact keys", () => {
  const events = { n: keyed(latest(Number)), line: String };
  const wire = testSource(events);
  const clock = fakeClock();
  const tape = record(wire.source, { redact: (row) => row });
  const first = createClient({ wire: tape.source }, { clock });
  first.events.wire.n("").on(() => {});
  first.events.wire.n("A").on(() => {});
  first.events.wire.line.on(() => {});
  wire.at(0).open();
  clock.advance(5);
  wire.raw("n", [""], "1");
  wire.raw("line", "now");
  clock.advance(10);
  wire.raw("n", ["A"], "2");
  first.end();
  const saved = JSON.parse(JSON.stringify(tape.read())) as Recording;
  const time = fakeClock([], 100);
  const next = createClient({ feed: replay(saved, events), all: replay(saved) }, { clock: time });
  const typed: unknown[] = [],
    inputs: unknown[] = [];
  const { n, line } = next.events.feed;
  n("").on((value) => typed.push([time.now(), value.toFixed()]));
  n("A").on((value) => typed.push([time.now(), value]));
  line.on((value) => typed.push([time.now(), value]));
  next.events.all.input.on((row) => inputs.push([time.now(), row.event, row.data]));
  Object.assign(saved.rows[0]!, { data: "mutated" });
  time.advance(4);
  expect(typed).toEqual([]);
  time.advance(11);
  expect(typed).toEqual([
    [105, "1"],
    [105, "now"],
    [115, 2],
  ]);
  expect(inputs).toEqual([
    [105, "n", "1"],
    [105, "line", "now"],
    [115, "n", "2"],
  ]);
  expect(n("A").status.getSnapshot().freshness).toBe("current");
  next.end();
  expect(time.pending()).toBe(0);
});

test("a fractional gap survives a JSON round trip and an early timer after a wall clock correction", () => {
  const time = fakeClock();
  const bus = local({ n: Number });
  const tape = record(bus.source, { redact: (input) => input });
  const live = createClient({ bus: tape.source }, { clock: time });
  live.events.bus.n.on(() => {});
  bus.raw("n", 1);
  time.advance(1.5);
  bus.raw("n", 2);
  live.end();
  const saved = JSON.parse(JSON.stringify(tape.read())) as Recording;
  expect(saved.rows.map(({ ms }) => ms)).toEqual([0, 1.5]);

  let correction = 0;
  const clock = {
    time,
    now: () => time.now() - correction,
    random: time.random,
    after(ms: number, run: Stop) {
      if (arguments.length !== 2) throw new Error("Use the two arguments of Clock.after.");
      return this.time.after(ms, run);
    },
  };
  const next = createClient({ feed: replay(saved) }, { clock });
  const seen: unknown[] = [];
  next.events.feed.input.on(({ data }) => seen.push([clock.now(), data]));
  time.advance(0);
  correction = 1;
  time.advance(1.5);
  expect(seen).toEqual([[1.5, 1]]);
  time.advance(1);
  expect(seen).toEqual([
    [1.5, 1],
    [3, 2],
  ]);
  next.end();
  expect(time.pending()).toBe(0);
});

test("an earlier event can schedule a listener change at the exact time of the next event", () => {
  const tape: Recording = {
    version: 1,
    evicted: 0,
    rows: [5, 10, 10, 12].map((ms, data) => ({ ms, data, event: "n" })),
  };
  const clock = fakeClock();
  const live = createClient({ feed: replay(tape, { n: Number }) }, { clock });
  const { n } = live.events.feed;
  const seen: number[] = [];
  n.on((value) => {
    if (value === 0) clock.after(5, () => clock.after(0, () => n.on((v) => seen.push(v))));
    if (value === 1) clock.after(0, () => seen.push(-1));
    if (value === 2) clock.after(0, live.end);
  });
  clock.advance(20);
  expect(seen).toEqual([1, -1, 2]);
  expect(clock.pending()).toBe(0);
});

test("pausing or losing the last subscription never rewinds playback or leaks a timer", () => {
  const clock = fakeClock();
  const tape: Recording = {
    version: 1,
    evicted: 0,
    rows: [0, 1, 200, 400].map((ms) => ({ ms, data: ms, event: "n" })),
  };
  const live = createClient({ feed: replay(tape) }, { clock });
  const seen: unknown[] = [];
  const listen = () => live.events.feed.input.on((row) => seen.push(row.data));
  const stop = listen();
  clock.advance(0);
  live.pause();
  expect(clock.pending()).toBe(0);
  clock.advance(2);
  live.resume();
  stop();
  clock.advance(110);
  expect(clock.pending()).toBe(0);
  listen();
  clock.advance(88);
  expect(seen).toEqual([0, 200]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("replay rejects malformed versions, routes, JSON and time before starting", () => {
  const row = { ms: 1, event: "n", data: true };
  const tape = { version: 1, evicted: 0, rows: [row] };
  for (const invalid of [
    null,
    {},
    { ...tape, version: 2 },
    { ...tape, evicted: -1 },
    { ...tape, evicted: 0.5 },
    { ...tape, evicted: 2 ** 53 },
    { ...tape, rows: [row, { ...row, ms: 0 }] },
    { ...tape, rows: new Proxy([row], { get: () => NaN }) },
    ...[
      { ms: NaN },
      { ms: -1 },
      { ms: 2 ** 53 },
      { event: "" },
      { key: 0 },
      { data: Infinity },
    ].map((bad) => ({
      ...tape,
      rows: [{ ...row, ...bad }],
    })),
  ]) {
    expect(() => replay(invalid)).toThrow(/recording/i);
  }
});

test("playback validates the saved fields without running getters or an array iterator", () => {
  let calls = 0;
  const row = { event: "n", ms: 0, data: 1 };
  const tape = { version: 1, evicted: 0, rows: [row] };
  function read() {
    calls++;
    return 0;
  }
  expect(() =>
    replay({
      ...tape,
      get evicted() {
        return read();
      },
    }),
  ).toThrow(/recording/);
  expect(() =>
    replay({
      ...tape,
      rows: [
        {
          ...row,
          get ms() {
            return read();
          },
        },
      ],
    }),
  ).toThrow(/recording/);
  Object.defineProperty(tape.rows, Symbol.iterator, { get: read });
  const clock = fakeClock();
  const live = createClient({ feed: replay(tape) }, { clock });
  const seen: unknown[] = [];
  live.events.feed.input.on((input) => seen.push(input));
  clock.advance(0);
  expect(seen).toEqual([row]);
  expect(calls).toBe(0);
  live.end();
});

test("a normal update projection keeps every event and time across a reconnect", () => {
  const time = setup();
  const events = { update: latest(Number), other: String };
  Object.defineProperty(events, "other", { enumerable: false });
  const wire = testSource(events, { policy: { retryMinMs: 2, retryMaxMs: 2 } });
  const tape = record(wire.source, { redact: (row) => row });
  const live = createClient({ feed: tape.source }, time);
  live.events.feed.update.on(() => {});
  live.events.feed.other.on(() => {});
  wire.at(0).open();
  wire.raw("update", 1);
  wire.at(0).down();
  time.clock.advance(5);
  wire.at(1).open();
  wire.at(0).joins[0]!.receive(99);
  wire.raw("update", 1);
  wire.raw("other", "hello");
  live.end();
  expect(tape.read().rows).toEqual([
    { ms: 0, event: "update", data: 1 },
    { ms: 5, event: "update", data: 1 },
    { ms: 5, event: "other", data: "hello" },
  ]);
  expect(time.clock.pending()).toBe(0);
});

test("a borrowed store records its sampled changes, not stale callbacks or repeated reads", () => {
  let notify: Stop = () => {};
  let count = 1;
  const feed = fromStore({
    getSnapshot: () => count,
    subscribe: (fn) => {
      notify = fn;
      return () => {};
    },
  });
  const tape = record(feed, { redact: (row) => row });
  const live = createClient({ feed: tape.source }, setup());
  const seen: number[] = [];
  live.events.feed.update.on((n) => seen.push(n));
  notify();
  count++;
  notify();
  live.end();
  count++;
  notify();
  expect(seen).toEqual([1, 2]);
  expect(tape.read().rows.map((row) => row.data)).toEqual(seen);
});

test("a rejected asynchronous redactor cannot interrupt the stream or escape as an unhandled rejection", async () => {
  const feed = local({ n: Number });
  const tape = record(feed.source, {
    // @ts-expect-error A redactor must be synchronous, including in JavaScript.
    redact: () => Promise.reject(new Error("Invalid redaction.")),
  });
  const live = createClient({ feed: tape.source }, setup());
  const seen: number[] = [];
  live.events.feed.n.on((n) => seen.push(n));
  feed.emit("n", 1);
  await Promise.resolve();
  expect(seen).toEqual([1]);
  expect(tape.read()).toEqual({ version: 1, evicted: 1, rows: [] });
  live.end();
});

test("recording captures existing joins even when their last listener has stopped", () => {
  const clock = fakeClock();
  const wire = testSource({ level: Number, other: Number }, { policy: { keepMs: 100 } });
  const tape = record(wire.source, { redact: (input) => input });
  const live = createClient({ feed: tape.source }, { clock });
  live.events.feed.other.on(() => {});
  wire.at(0).open();
  wire.raw("level", 2);
  const seen: number[] = [];
  const stop = live.events.feed.level.on((n) => seen.push(n));
  wire.raw("level", 3);
  stop();
  wire.raw("level", 4);
  clock.advance(100);
  wire.raw("level", 5);
  expect(seen).toEqual([3]);
  expect(tape.read()).toEqual({
    version: 1,
    evicted: 0,
    rows: [3, 4].map((data) => ({ ms: 0, event: "level", data })),
  });
  live.end();
});

test("time spent opening playback cannot skip a recording's first row at zero", () => {
  const time = fakeClock();
  const clock = {
    ...time,
    now() {
      time.jump(1);
      return time.now();
    },
  };
  const feed = replay({ version: 1, evicted: 0, rows: [{ ms: 0, event: "n", data: 1 }] });
  const live = createClient({ feed }, { clock });
  const seen: unknown[] = [];
  live.events.feed.input.on(({ data }) => seen.push(data));
  time.advance(0);
  expect(seen).toEqual([1]);
  live.end();
  expect(time.pending()).toBe(0);
});

test("playback time starts when a paused first subscription can open the source", () => {
  const clock = fakeClock();
  const feed = replay({ version: 1, evicted: 0, rows: [{ ms: 10, event: "n", data: 1 }] });
  const live = createClient({ feed }, { clock });
  live.pause();
  const seen: number[] = [];
  live.events.feed.input.on(() => seen.push(clock.now()));
  clock.advance(40);
  live.resume();
  clock.advance(9);
  expect(seen).toEqual([]);
  clock.advance(1);
  expect(seen).toEqual([50]);
  live.end();
});
