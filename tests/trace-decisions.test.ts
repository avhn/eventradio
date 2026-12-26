import { expect, test } from "bun:test";
import { createClient, keyed, type TraceEntry } from "eventradio";
import { ordered } from "eventradio/ordered";
import { fakeClock, testSource } from "eventradio/testing";
import { createRecorder } from "eventradio/trace";
import { identity } from "../src/channel.js";
import { setup } from "./helper.js";

test("the recorder ignores unknown codes, misplaced distances and truncated ordinals", () => {
  const recorder = createRecorder({ clock: fakeClock() });
  // @ts-expect-error An untyped caller can pass a decision outside the vocabulary.
  recorder.trace({ source: "desk", code: "other" });
  recorder.trace({ source: "desk", code: "open", distance: 1 });
  recorder.trace({ source: "desk", code: "join", channel: 2 ** 32 + 1 });
  expect(recorder.read().rows).toEqual([]);
});

test("the first eviction respects the default count and whole byte slots", () => {
  for (const [limits, count] of [
    [{}, 512],
    [{ bytes: 79 }, 1],
  ] as const) {
    const recorder = createRecorder({ clock: fakeClock(), limits });
    for (let i = 0; i <= count; i++) recorder.trace({ source: "desk", code: "open" });
    const { rows, evicted } = recorder.read();
    expect(evicted).toBe(1);
    expect(rows).toHaveLength(count);
    expect(rows[0]?.n).toBe(2);
  }
});

test("a passive watch retains no ordinal and exhausting tracing never denies admission", () => {
  const time = setup();
  const wire = testSource({ room: keyed(Number) }, { policy: { maxKeys: 1, keepMs: 0 } });
  const rows: TraceEntry[] = [];
  const client = createClient({ wire: wire.source }, { ...time, trace: (row) => rows.push(row) });
  const { room } = client.events.wire;
  const { run } = identity(room("probe")).host;
  for (let i = 0; i < 8; i++) room(String(i)).status.subscribe(() => {})();
  expect(run.trace?.ids.size).toBe(0);
  expect(rows).toEqual([]);
  // Simulate an already full session without creating thousands of upstream joins.
  run.trace!.next = 4096;
  const active = room("last");
  active.on(() => {});
  wire.at(0).open();
  wire.emit("room", ["last"], 1);
  expect(run.trace).toBeUndefined();
  expect(active.value.getSnapshot()).toBe(1);
  expect(time.errors).toEqual([]);
  client.end();
});

test("credential refresh, membership retries and borrowed disconnects have distinct scopes", () => {
  const owned = testSource({ count: Number });
  const borrowed = testSource({ count: Number }, { owner: "borrowed" });
  const rows: TraceEntry[] = [];
  const client = createClient(
    { owned: owned.source, borrowed: borrowed.source },
    {
      ...setup(),
      trace: (row) => rows.push(row),
    },
  );
  client.events.owned.count.on(() => {});
  owned.at(0).fail("refresh");
  client.events.borrowed.count.on(() => {});
  const peer = borrowed.at(0);
  peer.open();
  peer.joins[0]!.lost();
  peer.down();
  client.end();
  expect(rows.filter((row) => ["down", "refresh", "retry"].includes(row.code))).toEqual([
    { source: "owned", code: "down" },
    { source: "owned", code: "refresh" },
    { source: "owned", code: "retry" },
    { source: "borrowed", event: "count", channel: 1, code: "retry" },
    { source: "borrowed", code: "down" },
  ]);
});

test("old live changes, repeated page items and increasing duplicates each name their channel", async () => {
  const wire = testSource({
    counter: ordered({ mode: "increasing", decode: Number, position: (n) => n }),
    change: ordered({
      mode: "linked",
      decode: Number,
      position: (n) => n,
      previous: (n) => n - 10,
      seed: () => ({ at: 41, state: 0 }),
      snapshot: () => Promise.resolve(41),
      readSnapshot: (raw) => ({ at: Number(raw), state: 0 }),
      replay: () => Promise.resolve({ head: 51, end: 51, items: [51, 51] }),
      apply: (n) => n + 1,
    }),
  });
  const rows: TraceEntry[] = [];
  const client = createClient(
    { wire: wire.source },
    { ...setup(), trace: (row) => rows.push(row) },
  );
  client.events.wire.counter.on(() => {});
  client.events.wire.change.on(() => {});
  wire.at(0).open();
  wire.emit("counter", 7);
  wire.emit("counter", 7);
  expect(rows.at(-1)).toEqual({ source: "wire", event: "counter", channel: 1, code: "duplicate" });
  wire.emit("change", 41);
  const duplicate: TraceEntry = { source: "wire", event: "change", channel: 2, code: "duplicate" };
  expect(rows.at(-1)).toEqual(duplicate);
  await Promise.resolve();
  expect(rows.filter((row) => row.code === "duplicate" && row.channel === 2)).toEqual([
    duplicate,
    duplicate,
  ]);
  wire.emit("change", 91);
  expect(rows.find((row) => row.code === "gap")).toEqual({ ...duplicate, code: "gap" });
  client.end();
});

test("the hook receiver never exposes the session's private ordinal map", () => {
  const wire = testSource({ room: keyed(Number) });
  const receivers: unknown[] = [];
  const client = createClient(
    { wire: wire.source },
    {
      clock: fakeClock(),
      trace(this: unknown) {
        receivers.push(this);
      },
    },
  );
  client.events.wire.room("private").on(() => {});
  wire.at(0).open();
  client.end();
  expect(new Set(receivers)).toEqual(new Set([undefined]));
});

test("a delayed live change from a previous epoch is explained while proof is pending", () => {
  const wire = testSource({
    change: ordered({
      mode: "dense",
      decode: Number,
      position: (n) => n,
      seed: () => ({ at: { epoch: 1, seq: 1 }, state: 1 }),
      snapshot: () => Promise.resolve(1),
      readSnapshot: (raw) => ({ at: { epoch: 1, seq: 1 }, state: Number(raw) }),
      apply: (state) => state + 1,
    }),
  });
  const rows: TraceEntry[] = [];
  const client = createClient(
    { wire: wire.source },
    { ...setup(), trace: (row) => rows.push(row) },
  );
  client.events.wire.change.on(() => {});
  wire.at(0).open();
  wire.emit("change", 99);
  expect(rows.at(-1)).toEqual({ source: "wire", event: "change", channel: 1, code: "duplicate" });
  client.end();
});
