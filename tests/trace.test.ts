import { expect, test } from "bun:test";
import { createClient, keyed, latest, type Lifecycle, type TraceEntry } from "eventradio";
import { local } from "eventradio/local";
import { ordered } from "eventradio/ordered";
import { poll } from "eventradio/poll";
import { push } from "eventradio/push";
import { refetch } from "eventradio/query";
import { fromStore } from "eventradio/store";
import { fakeClock, testSource } from "eventradio/testing";
import { createRecorder } from "eventradio/trace";
import { webSocket } from "eventradio/websocket";
import { recordPrices } from "../examples/recipes/trace.js";
import { network } from "./wire.js";

test("the recorder keeps the newest decisions until they expire, without a timer", () => {
  const clock = fakeClock([], 700);
  const recorder = createRecorder({ clock, limits: { count: 3, bytes: 80, ageMs: 10 } });
  recorder.trace({ source: "desk", code: "attempt" });
  clock.advance(2);
  recorder.trace({ source: "desk", code: "open" });
  clock.advance(1);
  recorder.trace({ source: "desk", code: "join", event: "price", channel: 1 });
  const copy = recorder.read();
  expect(copy).toEqual({
    version: 1,
    evicted: 1,
    rows: [
      { n: 2, ms: 2, source: "desk", code: "open" },
      { n: 3, ms: 3, source: "desk", code: "join", event: "price", channel: 1 },
    ],
  });
  clock.advance(10);
  expect(recorder.read()).toEqual({ version: 1, evicted: 3, rows: [] });
  expect(copy.rows).toHaveLength(2);
  expect(clock.pending()).toBe(0);
});

test("a trace follows a subscription through the end of the session", () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  const desk = local({ price: latest(Number) });
  const client = createClient({ desk: desk.source }, { clock, trace: recorder.trace });
  client.events.desk.price.on(() => {});
  desk.emit("price", 7);
  client.end();
  expect(recorder.read().rows.map((row) => row.code)).toEqual([
    "attempt",
    "open",
    "join",
    "joined",
    "accept",
    "current",
    "leave",
    "end",
  ]);
});

test("only selected fields cross the recording boundary and reads cannot edit history", () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock, limits: { count: 1 } });
  const entry = {
    source: "desk",
    code: "gap" as const,
    channel: 2,
    event: "line",
    distance: 7,
    cause: "hidden",
    key: "private",
    data: {
      toJSON() {
        throw new Error("Do not read data.");
      },
    },
  };
  recorder.trace(entry);
  entry.distance = 8;
  const report = recorder.read();
  expect(report.rows[0]).toEqual({
    source: "desk",
    code: "gap",
    channel: 2,
    event: "line",
    distance: 7,
    n: 1,
    ms: 0,
  });
  expect(Object.isFrozen(report)).toBe(true);
  expect(Object.isFrozen(report.rows)).toBe(true);
  expect(Object.isFrozen(report.rows[0])).toBe(true);
  recorder.trace({ source: "desk", code: "end" });
  expect(recorder.read()).toEqual({
    version: 1,
    evicted: 1,
    rows: [{ n: 2, ms: 0, source: "desk", code: "end" }],
  });
  expect(report.rows[0]!.code).toBe("gap");
  expect(recordPrices([7, 9]).rows.filter((row) => row.code === "accept")).toHaveLength(2);
});

test("age is checked on write and on read, including after a clock correction", () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  const open = () => recorder.trace({ code: "open", source: "desk" });
  open();
  clock.jump(60_000);
  open();
  expect(recorder.read().evicted).toBe(1);
  clock.jump(-1);
  expect(recorder.read().evicted).toBe(2);
  open();
  clock.jump(59_999);
  expect(recorder.read().rows[0]).toMatchObject({ n: 3, ms: 60_000 });
  clock.advance(1);
  expect(recorder.read().rows).toEqual([]);
  for (const limits of [{ count: 0 }, { ageMs: -1 }, { bytes: 39 }, { bytes: 42.5 }])
    expect(() => createRecorder({ limits })).toThrow(RangeError);
});

test("a throwing trace disables itself for all sources without reporting another error", () => {
  let calls = 0;
  const a = local({ note: String });
  const b = local({ note: String });
  const events: string[] = [];
  const client = createClient(
    { a: a.source, b: b.source },
    {
      clock: fakeClock(),
      trace() {
        if (++calls === 5) throw new Error("Stop tracing.");
      },
      onError: (p) => events.push(p.code),
    },
  );
  for (const feed of Object.values(client.events)) feed.note.on((n) => events.push(n));
  a.emit("note", "one");
  b.emit("note", "two");
  client.end();
  expect(calls).toBe(5);
  expect(events).toEqual(["one", "two"]);
});

test("a rejected hook cannot interrupt delivery or keep observing the session", async () => {
  const feed = local({ count: Number });
  const failure = Promise.withResolvers<void>();
  const codes: string[] = [];
  const client = createClient(
    { feed: feed.source },
    {
      clock: fakeClock(),
      trace({ code }): unknown {
        codes.push(code);
        if (code === "accept") return failure.promise;
      },
    },
  );
  const values: number[] = [];
  client.events.feed.count.on((value) => values.push(value));
  feed.emit("count", 1);
  failure.reject(new Error("The trace stopped."));
  await failure.promise.catch(() => {});
  feed.emit("count", 2);
  client.end();
  expect(codes).toEqual(["attempt", "open", "join", "joined", "accept"]);
  expect(values).toEqual([1, 2]);
});

test("the same key in different events and sources gets separate numbers", () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  const a = testSource({ n: keyed(Number), m: keyed(Number) });
  const b = testSource({ n: keyed(Number) });
  const live = createClient({ a: a.source, b: b.source }, { clock, trace: recorder.trace });
  for (const item of [live.events.a.n, live.events.a.m, live.events.b.n])
    item("private").on(() => {});
  a.at(0).open();
  b.at(0).open();
  live.end();
  const rows = recorder.read().rows;
  expect(rows.filter((row) => row.code === "joined").map((row) => row.channel)).toEqual([1, 2, 3]);
  expect(rows.filter((row) => row.code === "end").map((row) => row.source)).toEqual(["a", "b"]);
  expect(JSON.stringify(rows)).not.toContain("private");
  expect(clock.pending()).toBe(0);
});

test("keys keep distinct ordinals across joins, release, a new handle and a retry", () => {
  const clock = fakeClock();
  const wire = testSource({ room: keyed(Number), news: Number }, { policy: { keepMs: 0 } });
  const recorder = createRecorder({ clock });
  const client = createClient(
    { wire: wire.source },
    { clock, trace: recorder.trace, onError() {} },
  );
  const { room, news } = client.events.wire;
  const unwatch = room("x").status.subscribe(() => {});
  expect(recorder.read().rows).toEqual([]);
  unwatch();
  const stop = room("x").on(() => {});
  wire.at(0).open();
  const remove = room("x").on(() => {});
  room("").on(() => {});
  news.on(() => {});
  stop();
  remove();
  room("x").on(() => {});
  wire.at(0).down();
  clock.advance(125);
  wire.at(1).open();
  client.end();
  const report = recorder.read();
  const joins = report.rows.filter((row) => row.code === "join").map((row) => row.channel);
  expect(joins).toEqual([1, 2, 3, 1, 2, 3, 1]);
  wire.at(1).joins[0]!.receive(900);
  wire.at(1).fail("refused");
  expect(recorder.read()).toEqual(report);
  expect(clock.pending()).toBe(0);
});

test("an early message, the login, a key, data, a thrown error and a close reason never reach the trace", () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  const hook: TraceEntry[] = [];
  const wire = network();
  const key = "private-room",
    url = "wss://example.org/private-url",
    login = "private-token";
  const feed = webSocket(
    () => ({ url, login, protocols: ["private-protocol"] }),
    {
      news: keyed(String),
    },
    { make: wire.make },
  );
  const errors: string[] = [];
  const client = createClient(
    { feed },
    {
      clock,
      trace(entry) {
        hook.push(entry);
        recorder.trace(entry);
      },
      onError: (problem) => errors.push(String(problem.cause)),
    },
  );
  client.events.feed.news(key).on((data) => {
    throw new Error(`private-message: ${data}`);
  });
  const socket = wire.sockets[0]!;
  socket.open();
  expect(socket.sent).toEqual([login]);
  socket.message(JSON.stringify({ event: "private-unknown", data: "private-text" }));
  socket.message(JSON.stringify({ event: "news", key, data: "private-payload" }));
  socket.message(JSON.stringify({ type: "ready" }));
  const close = { code: 1006, reason: "private-reason" };
  socket.listeners.get("close")!(close);
  client.end();
  expect(errors[0]).toContain("private-message: private-payload");
  expect(JSON.stringify(hook)).not.toContain("private-");
  expect(JSON.stringify(recorder.read())).not.toContain("private-");
  expect(hook.filter((row) => row.code === "buffer")).toHaveLength(2);
  expect(hook).toContainEqual({ source: "feed", event: "news", channel: 1, code: "error" });
  for (const code of ["down", "loss", "retry", "end"] as const)
    expect(hook.map((row) => row.code)).toContain(code);
});

test("a gap explains the distance and repair, not the positions or restored data", async () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  let revision = 81_771;
  const feed = local({
    price: ordered({
      mode: "dense",
      decode: Number,
      position: (n) => n,
      snapshot: () => Promise.resolve(revision),
      readSnapshot: (raw) => ({ at: Number(raw), state: "private-price" }),
      apply: (state) => state,
      replay: () => Promise.resolve("expired" as const),
    }),
  });
  const client = createClient({ feed: feed.source }, { clock, trace: recorder.trace });
  const price = client.events.feed.price;
  price.on(() => {});
  await Promise.resolve();
  revision += 2;
  feed.emit("price", revision);
  feed.emit("price", revision);
  await Promise.resolve();
  await Promise.resolve();
  expect(price.status.getSnapshot().freshness).toBe("current");
  client.end();
  const report = recorder.read();
  expect(report.rows.find((row) => row.code === "gap")).toMatchObject({ channel: 1, distance: 2 });
  expect(report.rows.filter((row) => row.channel).map((row) => row.code)).toEqual([
    "join",
    "joined",
    "snapshot",
    "restored",
    "current",
    "gap",
    "loss",
    "buffer",
    "replay",
    "duplicate",
    "expired",
    "snapshot",
    "restored",
    "current",
    "leave",
  ]);
  expect(JSON.stringify(report)).not.toMatch(/81771|81773|private-price/);
  expect(clock.pending()).toBe(0);
});

test("a failed snapshot explains the recovery retry without reporting the error text", async () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  const first = Promise.withResolvers<number>();
  const second = Promise.withResolvers<number>();
  let requests = 0;
  const feed = local({
    count: ordered({
      mode: "dense",
      decode: Number,
      position: (n) => n,
      snapshot: () => (++requests === 1 ? first.promise : second.promise),
      readSnapshot: (raw) => ({ at: Number(raw), state: Number(raw) }),
      apply: (total) => total + 1,
    }),
  });
  const client = createClient(
    { feed: feed.source },
    { clock, trace: recorder.trace, onError() {} },
  );
  client.events.feed.count.on(() => {});
  first.reject(new Error("private failure"));
  await first.promise.catch(() => {});
  clock.advance(125);
  second.resolve(7);
  await second.promise;
  client.end();
  const rows = recorder.read().rows;
  expect(rows.filter((row) => row.code === "retry")).toMatchObject([
    { event: "count", channel: 1, ms: 0 },
  ]);
  expect(rows.filter((row) => row.code === "snapshot").map((row) => row.ms)).toEqual([0, 125]);
  expect(JSON.stringify(rows)).not.toContain("private");
  expect(clock.pending()).toBe(0);
});

test("an unchanged store sample is a duplicate, not another accepted change", () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  let notify!: () => void;
  const feed = fromStore({
    getSnapshot: () => 7,
    subscribe(callback) {
      notify = callback;
      return () => {};
    },
  });
  const client = createClient({ feed }, { clock, trace: recorder.trace });
  client.events.feed.update.on(() => {});
  notify();
  client.end();
  expect(
    recorder
      .read()
      .rows.filter((row) => row.channel)
      .map((row) => row.code),
  ).toEqual(["join", "joined", "accept", "duplicate", "leave"]);
  expect(clock.pending()).toBe(0);
});

test("a planned reconnect has a rebuild decision and no failure or backoff", () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  const wire = network();
  const feed = webSocket(
    "wss://example.org",
    { price: keyed(Number) },
    {
      make: wire.make,
      keepMs: 2,
      protocol: { join: () => "join", read: () => undefined },
    },
  );
  const client = createClient({ feed }, { clock, trace: recorder.trace });
  const { price } = client.events.feed;
  const stop = price("one").on(() => {});
  price("two").on(() => {});
  wire.sockets[0]!.open();
  stop();
  clock.advance(4);
  expect(wire.sockets).toHaveLength(2);
  client.end();
  expect(
    recorder
      .read()
      .rows.filter((row) => !row.channel)
      .map((row) => row.code),
  ).toEqual(["attempt", "open", "rebuild", "attempt", "end"]);
  expect(clock.pending()).toBe(0);
});

test("a reentrant event waits behind delivery and a full queue reports one overflow", () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  const feed = local({ n: Number }, { count: 2, ageMs: 10, bytes: 4096 });
  const client = createClient(
    { feed: feed.source },
    { clock, trace: recorder.trace, onError() {} },
  );
  client.events.feed.n.on((n) => {
    feed.emit("n", n + 1);
    feed.emit("n", n + 2);
  });
  feed.emit("n", 1);
  client.end();
  const codes = recorder
    .read()
    .rows.filter((row) => row.channel === 1)
    .map((row) => row.code);
  expect(codes.filter((code) => code === "buffer")).toHaveLength(1);
  expect(codes.filter((code) => code === "overflow")).toHaveLength(1);
  expect(codes).toContain("loss");
  expect(clock.pending()).toBe(0);
});

test("only accepted hints and actual batched refreshes are counted", () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  let send!: (value: unknown) => void;
  const audience = "private_login";
  const alerts = push(
    (read) => {
      send = read;
      return () => {};
    },
    { audience },
  );
  const client = createClient({ alerts }, { clock, trace: recorder.trace });
  let calls = 0;
  refetch(
    client.events.alerts.hint,
    {
      getQueryCache: () => ({ findAll: () => [] }),
      invalidateQueries() {
        calls++;
        return Promise.resolve();
      },
    },
    ["private_query"],
    { batchMs: 1, spreadMs: 0 },
  );
  send({ audience: "other", id: "private_0" });
  send({ audience, id: "private_1" });
  send({ audience, id: "private_1" });
  send({ audience, id: "private_2" });
  clock.advance(1);
  client.end();
  const report = recorder.read();
  expect(JSON.stringify(report)).not.toContain("private_");
  expect(calls).toBe(1);
  expect(
    report.rows
      .filter((row) => ["hint", "duplicate", "refresh"].includes(row.code))
      .map((row) => [row.code, row.channel]),
  ).toEqual([
    ["hint", 1],
    ["duplicate", 1],
    ["hint", 1],
    ["refresh", 1],
  ]);
  expect(clock.pending()).toBe(0);
});

test("a failed refresh identifies the triggering channel without the query key", async () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  const wire = testSource({ count: keyed(Number) });
  const client = createClient(
    { wire: wire.source },
    { clock, trace: recorder.trace, onError() {} },
  );
  const result = Promise.withResolvers<void>();
  refetch(
    client.events.wire.count("private-key"),
    { getQueryCache: () => ({ findAll: () => [] }), invalidateQueries: () => result.promise },
    ["private-query"],
  );
  wire.at(0).open();
  clock.advance(25);
  result.reject(new Error("private-error"));
  await result.promise.catch(() => {});
  client.end();
  const rows = recorder.read().rows;
  expect(rows.filter((row) => row.code === "error")).toMatchObject([
    { event: "count", source: "wire", channel: 1 },
  ]);
  expect(JSON.stringify(rows)).not.toContain("private");
  expect(clock.pending()).toBe(0);
});

test("a poll comparison suppresses a duplicate, not the next change", async () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  let raw = 5;
  const feed = poll(
    () => ({ nextMs: 1, change: { event: "count", raw } }),
    { count: Number },
    { equal: Object.is },
  );
  const client = createClient({ feed }, { clock, trace: recorder.trace });
  client.events.feed.count.on(() => {});
  await Promise.resolve();
  clock.advance(1);
  await Promise.resolve();
  raw++;
  clock.advance(1);
  await Promise.resolve();
  client.end();
  expect(
    recorder
      .read()
      .rows.filter((row) => row.channel === 1)
      .map((row) => row.code),
  ).toEqual(["join", "joined", "accept", "duplicate", "accept", "leave"]);
});

test("pausing, waking and refusing a source leave an explanation but no scheduled retry", () => {
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  const feed = testSource({ count: Number });
  let controls!: Parameters<Lifecycle>[0];
  const client = createClient(
    { feed: feed.source },
    {
      clock,
      trace: recorder.trace,
      onError() {},
      lifecycle(c) {
        controls = c;
        return () => {};
      },
    },
  );
  client.events.feed.count.on(() => {});
  controls.pause();
  controls.pause();
  controls.wake();
  client.resume();
  controls.resume();
  feed.at(1).fail("refused");
  client.end();
  const codes = recorder.read().rows.map((row) => row.code);
  expect(codes.filter((code) => code === "pause")).toHaveLength(1);
  expect(codes).toContain("resume");
  expect(codes).toContain("wake");
  expect(codes).toContain("refused");
  expect(codes).not.toContain("retry");
  expect(clock.pending()).toBe(0);
});
