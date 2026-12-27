import { expect, test } from "bun:test";
import { createClient } from "eventradio";
import { createStream, type StreamEntry, type StreamStore } from "eventradio/server/sse";
import { sse } from "eventradio/sse";
import { fakeClock } from "eventradio/testing";

const url = "https://example.org/feed";
function request(id?: string, controller = new AbortController()) {
  return new Request(url, {
    signal: controller.signal,
    headers: id === undefined ? {} : { "Last-Event-ID": id },
  });
}

// Read individual blocks independently of the client parser.
function read(response: Response) {
  const reader = response.body!.getReader();
  const decoder = new TextDecoder();
  async function block() {
    const next = await reader.read();
    return next.done ? "" : decoder.decode(next.value);
  }
  return {
    block,
    async change() {
      const wire = await block();
      const match = /^id: (\d+):(\d+)\nevent: ([^\n]+)\ndata: ([^\n]+)\n\n$/.exec(wire);
      if (!match) throw new Error("Check the SSE event framing.");
      const value: unknown = JSON.parse(match[4]!);
      expect(value).toMatchObject({
        at: { epoch: Number(match[1]), seq: Number(match[2]) },
        event: match[3],
      });
      return value;
    },
    cancel: () => reader.cancel(),
  };
}

test("one dense history cut agrees with the snapshot, live stream and replay after trimming", async () => {
  const clock = fakeClock();
  const stream = createStream<{ count: number }>({ history: { epoch: 7, count: 2 }, clock });
  const before = stream.publish("count", 1);
  expect(before).toEqual({ epoch: 7, seq: 1 });
  stream.publish("count", 2);
  stream.publish("count", 3);
  const cut = stream.snapshot((at) => at.seq);
  expect(cut).toEqual({ at: { epoch: 7, seq: 3 }, state: 3 });
  const replay = stream.replay(before);
  if (replay === "expired") throw new Error("Keep the last two changes for replay.");
  const peer = read(stream.respond(request("7:1")));
  stream.publish("count", 4);
  stream.publish("count", 5);
  expect(await peer.block()).toContain("id: 7:1\n\n");
  const items = [await peer.change(), await peer.change()];
  expect(items).toEqual(
    [2, 3].map((seq) => ({ at: { epoch: 7, seq }, event: "count", data: seq })),
  );
  expect(replay).toEqual({
    head: cut.at,
    end: cut.at,
    items: items.map((item) => JSON.stringify(item)),
  });
  expect(stream.replay(before)).toBe("expired");
  expect(await peer.change()).toMatchObject({ data: 4 });
  expect(await peer.change()).toMatchObject({ data: 5 });
  await peer.cancel();
  expect(clock.pending()).toBe(0);
});

test("a comment keeps an idle reader alive without resetting its id", async () => {
  const clock = fakeClock();
  const stream = createStream<{ note: string }>({ clock, heartbeatMs: 25, retryMs: 125 });
  const response = stream.respond(request());
  expect(response.headers.get("content-type")).toBe("text/event-stream; charset=utf-8");
  expect(response.headers.get("cache-control")).toContain("no-store");
  expect(response.headers.get("cache-control")).toContain("no-transform");
  expect(response.headers.get("x-accel-buffering")).toBe("no");
  const peer = read(response);
  expect(await peer.block()).toBe("retry: 125\nid: 0:0\n\n");
  clock.advance(25);
  expect(await peer.block()).toMatch(/^:[^\n]*\n\n$/);
  stream.publish("note", "new");
  expect(await peer.block()).toBe('id: 0:1\nevent: note\ndata: "new"\n\n');
  clock.advance(25);
  expect(await peer.block()).toStartWith(":");
  await peer.cancel();
  expect(clock.pending()).toBe(0);
});

test("a poisoned, future or trimmed id asks for a snapshot and the next live id resumes normally", async () => {
  const clock = fakeClock();
  const stream = createStream<{ count: number }>({ clock, history: { epoch: 0, count: 1 } });
  stream.publish("count", 1);
  stream.publish("count", 2);
  for (const id of [
    "",
    "0:0",
    "1:2",
    "00:1",
    "0:01",
    "0:1e0",
    "0:+1",
    "0:-1",
    "0:99",
    "0:1,0:2",
    "0:1\tbad",
    "9".repeat(8000),
    "0:9007199254740992",
  ]) {
    const reader = read(stream.respond(request(id)));
    expect(await reader.block()).toBe(
      'retry: 3000\nid: 0:2\nevent: expired\ndata: {"head":{"epoch":0,"seq":2}}\n\n',
    );
    await reader.cancel();
  }
  const reader = read(stream.respond(request("bogus")));
  await reader.block();
  stream.publish("count", 3);
  expect(await reader.change()).toMatchObject({ at: { seq: 3 } });
  await reader.cancel();
  stream.publish("count", 4);
  const resumed = read(stream.respond(request("0:3")));
  expect(await resumed.block()).toEndWith("id: 0:3\n\n");
  expect(await resumed.change()).toMatchObject({ data: 4 });
  await resumed.cancel();
  expect(clock.pending()).toBe(0);
});

test("field separators cannot turn JSON into another event, id or retry hint", async () => {
  const stream = createStream<Record<string, string>>({ clock: fakeClock() });
  const reader = read(stream.respond(request()));
  await reader.block();
  for (const name of [
    "",
    "expired",
    "\ud800",
    "x\rdata: bad",
    "x\nid: bad",
    "x\u0000",
    "x\u001f",
    "x\u007f",
    "x\u0085",
    "x\u2028",
    "x\u2029",
    "x".repeat(257),
  ]) {
    expect(() => stream.publish(name, "not sent")).toThrow(TypeError);
  }
  const data = "\0\n\rid: BAD\r\n\r\nretry: 0\n\nevent: expired\t\u007f\u0085\u2028\u2029\ud800";
  stream.publish("  city: Tokyo", data);
  const block = await reader.block();
  expect(block.split("\n")).toHaveLength(5);
  expect(block).toStartWith("id: 0:1\nevent:   city: Tokyo\ndata: ");
  const line = block.split("\n")[2]!;
  expect(line).not.toMatch(/[\p{Cc}\u2028\u2029]/u);
  expect(JSON.parse(line.slice(6))).toBe(data);
  await reader.cancel();
});

test("a request abort releases a reader immediately, including before and during a read", async () => {
  const clock = fakeClock();
  const stream = createStream<{ note: number }>({ clock, limits: { maxClients: 1 } });
  const first = new AbortController();
  const response = stream.respond(request(undefined, first));
  expect(clock.pending()).toBe(1);
  expect(stream.respond(request()).status).toBe(503);
  first.abort();
  expect(clock.pending()).toBe(0);
  expect(await read(response).block()).toBe("");
  expect(stream.respond(request(undefined, first)).status).toBe(204);
  expect(stream.respond(new Request(url, { method: "POST" })).status).toBe(405);
  const second = new AbortController();
  const reader = read(stream.respond(request(undefined, second)));
  await reader.block();
  const waiting = reader.block();
  second.abort();
  expect(clock.pending()).toBe(0);
  expect(await waiting).toBe("");
  const third = new AbortController();
  const active = read(
    stream.respond(request(undefined, third), () => {
      third.abort();
      return true;
    }),
  );
  await active.block();
  stream.publish("note", 1);
  expect(await active.block()).toBe("");
  await active.cancel();
  expect(clock.pending()).toBe(0);
});

test("an earlier request listener cannot keep a signed-out reader subscribed", async () => {
  const clock = fakeClock();
  const stream = createStream<{ note: number }>({ clock, limits: { maxClients: 1 } });
  for (const capture of [false, true]) {
    const login = new AbortController();
    const input = request(undefined, login);
    input.signal.addEventListener("abort", (event) => event.stopImmediatePropagation(), capture);
    const peer = read(stream.respond(input));
    await peer.block();
    stream.publish("note", 1);
    login.abort();
    if (!capture) expect(clock.pending()).toBe(0);
    // Even an earlier capture listener cannot make an already queued block readable.
    expect(await peer.block()).toBe("");
    expect(clock.pending()).toBe(0);
  }
});

async function handoff({ locked = false, intercept = false } = {}) {
  const clock = fakeClock();
  const stream = createStream<{ x: number }>({ clock, limits: { ageMs: 10 } });
  const controller = new AbortController();
  const input = request(undefined, controller);
  if (intercept)
    input.signal.addEventListener("abort", (event) => event.stopImmediatePropagation(), true);
  const filtered = Promise.withResolvers<void>();
  let checks = 0;
  const body = stream.respond(input, () => {
    checks++;
    filtered.resolve();
    return true;
  }).body!;
  const reader = body.getReader();
  await reader.read();
  const pending = reader.read().catch(() => undefined);
  await Promise.resolve();
  reader.releaseLock();
  await pending;
  // A replacement may have acquired the lock without requesting its first block yet.
  const next = locked ? body.getReader() : undefined;
  stream.publish("x", 1);
  await filtered.promise;
  return {
    clock,
    controller,
    stream,
    replacement: () => next ?? body.getReader(),
    checks: () => checks,
  };
}

for (const reason of ["abort", "intercepted abort", "expiry", "expiry with a late timer"]) {
  test(`a replacement reader cannot receive an orphaned block after ${reason}`, async () => {
    for (const locked of [false, true]) {
      const { clock, controller, replacement } = await handoff({
        locked,
        intercept: reason === "intercepted abort",
      });
      if (reason === "expiry") clock.advance(10);
      else if (reason === "expiry with a late timer") clock.jump(10);
      else controller.abort();
      const reader = replacement();
      try {
        const result = await reader.read().catch((cause: unknown) => cause);
        expect(result).toBeInstanceOf(Error);
        expect(clock.pending()).toBe(0);
      } finally {
        reader.releaseLock();
      }
    }
  });
}

test("a replacement reader can take a fresh block without repeating the filter", async () => {
  const { clock, stream, replacement, checks } = await handoff();
  clock.advance(9);
  const reader = replacement();
  const decoder = new TextDecoder();
  expect(decoder.decode((await reader.read()).value)).toContain("data: 1");
  expect(checks()).toBe(1);
  stream.publish("x", 2);
  expect(decoder.decode((await reader.read()).value)).toContain("data: 2");
  expect(checks()).toBe(2);
  await reader.cancel();
  expect(clock.pending()).toBe(0);
});

test("history is immutable and the same audience check covers replay, reentrant publication and live events", async () => {
  const clock = fakeClock();
  const stream = createStream<{ note: { who: string; n: number } }>({
    clock,
    history: { epoch: 0, count: 3 },
  });
  const original = { who: "A", n: 1 };
  stream.publish("note", original);
  original.n = 100;
  stream.publish("note", { who: "B", n: 2 });
  const first = read(
    stream.respond(request("0:0"), (event, data) => {
      expect(event).toBe("note");
      if (data.n === 1) stream.publish("note", { who: "A", n: 4 });
      data.n = -1;
      return data.who === "A";
    }),
  );
  const other = read(stream.respond(request("0:0")));
  stream.publish("note", { who: "B", n: 3 });
  await first.block();
  await other.block();
  expect(await first.change()).toMatchObject({ data: { n: 1 } });
  expect(await first.change()).toMatchObject({ data: { n: 4 } });
  for (const n of [1, 2, 3, 4]) expect(await other.change()).toMatchObject({ data: { n } });
  await first.cancel();
  await other.cancel();
  expect(clock.pending()).toBe(0);
});

test("a failing permission check closes only its own reader and can never approve by returning a promise", async () => {
  const clock = fakeClock();
  const stream = createStream<{ note: number }>({ clock });
  const broken = read(
    stream.respond(request(), () => {
      throw new Error("Denied.");
    }),
  );
  // @ts-expect-error An asynchronous filter must not authorize an event by accident.
  const late = read(stream.respond(request(), () => Promise.resolve(true)));
  const other = read(stream.respond(request()));
  for (const peer of [broken, late, other]) await peer.block();
  stream.publish("note", 1);
  expect(await broken.block()).toBe("");
  expect(await late.block()).toBe("");
  expect(await other.block()).toContain("data: 1");
  await other.cancel();
  expect(clock.pending()).toBe(0);
});

test("slow readers are bounded independently by count, UTF-8 bytes and wall time", async () => {
  for (const limits of [{ count: 2 }, { bytes: 90 }, { ageMs: 15 }]) {
    const clock = fakeClock();
    const stream = createStream<{ note: string }>({ clock, limits });
    const slow = read(stream.respond(request()));
    const fast = read(stream.respond(request()));
    await slow.block();
    await fast.block();
    for (let i = 0; i < 3; i++) {
      stream.publish("note", "東京東京東京");
      expect(await fast.block()).toContain(`id: 0:${i + 1}`);
      clock.jump(5);
    }
    expect(await slow.block()).toBe("");
    expect(clock.pending()).toBe(1);
    await fast.cancel();
    expect(clock.pending()).toBe(0);
  }
});

test("a clock rollback cannot hide an expired block behind one with a later deadline", async () => {
  for (const late of [false, true]) {
    const clock = fakeClock([], 1000);
    const feed = createStream<{ n: number }>({ clock, limits: { ageMs: 100, maxClients: 1 } });
    const peer = read(feed.respond(request()));
    await peer.block();
    feed.publish("n", 1);
    clock.jump(-50);
    feed.publish("n", 2);
    if (late) clock.jump(100);
    else clock.advance(100);
    if (!late) expect(clock.pending()).toBe(0);
    expect(await peer.block()).toBe("");
    expect(clock.pending()).toBe(0);
    const next = feed.respond(request());
    expect(next.status).toBe(200);
    await next.body!.cancel();
  }
});

test("even completely unread responses release their slots and deadlines", () => {
  const clock = fakeClock();
  const stream = createStream<{ note: string }>({ clock, limits: { maxClients: 8, ageMs: 20 } });
  for (let i = 0; i < 8; i++) stream.respond(request());
  expect(clock.pending()).toBe(8);
  expect(stream.respond(request()).status).toBe(503);
  clock.advance(20);
  expect(clock.pending()).toBe(0);
  const controller = new AbortController();
  expect(stream.respond(request(undefined, controller)).status).toBe(200);
  controller.abort();
  expect(clock.pending()).toBe(0);
});

test("retention expires by encoded bytes or age and large replay never sends a partial cut", async () => {
  const clock = fakeClock();
  const stream = createStream<{ x: string }>({
    clock,
    history: { epoch: 0, bytes: 10, ageMs: 10 },
  });
  stream.publish("x", "東");
  stream.publish("x", "京");
  expect(stream.replay(0)).toBe("expired");
  expect(stream.replay(1)).toMatchObject({ head: { seq: 2 } });
  clock.jump(10);
  expect(stream.replay(1)).toBe("expired");
  expect(stream.replay(2)).toMatchObject({ items: [] });
  expect(stream.replay({ epoch: 0, seq: 3 })).toBe("expired");
  const small = createStream<{ x: number }>({
    clock,
    history: { epoch: 10, count: 5 },
    limits: { count: 2 },
  });
  for (const n of [1, 2, 3]) small.publish("x", n);
  const reader = read(small.respond(request("10:0")));
  expect(await reader.block()).toContain("id: 10:3\nevent: expired");
  small.publish("x", 4);
  expect(await reader.change()).toMatchObject({ data: 4 });
  await reader.cancel();
});

test("a clock rollback cannot keep an expired change in replay or resume", async () => {
  const clock = fakeClock([], 1000);
  const feed = createStream<{ n: number }>({ clock, history: { epoch: 1, ageMs: 100 } });
  const first = feed.publish("n", 1);
  clock.jump(-50);
  const second = feed.publish("n", 2);
  clock.advance(99);
  expect(feed.replay(first)).not.toBe("expired");
  feed.publish("n", 3);
  clock.advance(1);
  expect(feed.replay(first)).toBe("expired");
  expect(feed.replay(second)).toMatchObject({ head: { seq: 3 } });
  const peer = read(feed.respond(request("1:1")));
  expect(await peer.block()).toContain("id: 1:3\nevent: expired");
  await peer.cancel();
});

test("the default source receives the largest admitted ASCII event including its history envelope", async () => {
  const clock = fakeClock();
  const feed = createStream<{ line: string }>({ clock, history: { epoch: 0, count: 2 } });
  const envelope = JSON.stringify({ at: { epoch: 0, seq: 1 }, event: "line", data: "" });
  const input = "m".repeat(262144 / 2 - envelope.length);
  const source = sse(
    url,
    { line: String },
    {
      fetch: (address, init) => Promise.resolve(feed.respond(new Request(address, init))),
    },
  );
  const received = Promise.withResolvers<string>();
  const client = createClient({ source }, { clock, onError: received.reject });
  try {
    client.events.source.line.on(received.resolve);
    expect(() => feed.publish("line", input + "m")).toThrow("SSE.line");
    expect(feed.publish("line", input)).toEqual({ epoch: 0, seq: 1 });
    expect(JSON.parse(await received.promise)).toMatchObject({ data: input });
  } finally {
    client.end();
    expect(clock.pending()).toBe(0);
  }
});

test("invalid limits and values fail before publication and never consume an id", () => {
  for (const history of [{ epoch: 0, count: 0 }, { epoch: -1 }, { epoch: 0, count: 1.5 }])
    expect(() => createStream({ history })).toThrow(RangeError);
  for (const options of [
    { heartbeatMs: Infinity },
    { retryMs: NaN },
    { limits: { ageMs: 0 } },
    { limits: { maxClients: -1 } },
    { limits: { bytes: Infinity } },
  ])
    expect(() => createStream(options)).toThrow(RangeError);
  const bounded = createStream<{ x: string }>({ history: { epoch: 4, bytes: 6 } });
  expect(() => bounded.publish("x", "東京")).toThrow(RangeError);
  expect(bounded.publish("x", "東")).toEqual({ epoch: 4, seq: 1 });
  const stream = createStream<{ note: unknown }>({ clock: fakeClock(), limits: { bytes: 128 } });
  const circular: unknown[] = [];
  circular.push(circular);
  for (const data of [undefined, circular, 1n, "京".repeat(40)])
    expect(() => stream.publish("note", data)).toThrow("SSE.note");
  expect(stream.publish("note", 1)).toEqual({ epoch: 0, seq: 1 });
});

test("invalid replay positions cannot reach a shared store and a snapshot cannot defer its read", () => {
  const feed = createStream<{ delta: number }>({
    clock: fakeClock(),
    history: {
      head: () => ({ epoch: 0, seq: 1 }),
      read(after) {
        expect(after).toEqual({ epoch: 0, seq: 0 });
        return [{ event: "delta", json: "1" }];
      },
      append: () => {
        throw new Error("Do not publish during recovery.");
      },
    },
  });
  for (const invalid of [null, {}, { epoch: "0", seq: 0 }, -1, 0.1, Infinity]) {
    // @ts-expect-error A request can carry malformed JSON even when callers use TypeScript.
    expect(feed.replay(invalid)).toBe("expired");
  }
  const cursor = { epoch: 0, seq: 0, extra: "not part of the position" };
  expect(feed.replay(cursor)).toMatchObject({ head: { seq: 1 } });
  // @ts-expect-error An asynchronous read cannot certify the current position.
  expect(() => feed.snapshot(() => Promise.resolve(1))).toThrow("synchronously");
});

test("the largest safe cursor round-trips and an older epoch cannot resume it", async () => {
  const clock = fakeClock();
  const max = Number.MAX_SAFE_INTEGER;
  const head = { epoch: max, seq: max };
  const feed = createStream<{ count: number }>({
    clock,
    history: {
      head: () => head,
      append: () => {
        throw new Error("Do not publish during recovery.");
      },
      read: () => [{ event: "count", json: "7" }],
    },
  });
  const peer = read(feed.respond(request(`${max}:${max - 1}`)));
  expect(await peer.block()).toEndWith(`id: ${max}:${max - 1}\n\n`);
  expect(await peer.change()).toEqual({ at: head, event: "count", data: 7 });
  await peer.cancel();
  const stale = read(feed.respond(request(`${max - 1}:${max}`)));
  expect(await stale.block()).toContain(`id: ${max}:${max}\nevent: expired`);
  await stale.cancel();
  expect(clock.pending()).toBe(0);
});

function sharedHistory(): StreamStore {
  const entries: StreamEntry[] = [];
  return {
    head: () => ({ epoch: 1, seq: entries.length }),
    append(entry) {
      entries.push(entry);
      return this.head();
    },
    read: (after, through) => entries.slice(after.seq, through.seq),
  };
}

test("a shared publisher reserves space for a longer position before committing", async () => {
  // The decoded data sets the limit for ASCII and the UTF-8 frame sets it for Japanese.
  for (const data of ["a", "東京".repeat(32)]) {
    const clock = fakeClock();
    const history = sharedHistory();
    const sender = createStream<{ n: string }>({ history, clock });
    for (let i = 1; i <= 8; i++) sender.publish("n", data);
    const sample = read(sender.respond(request("1:7")));
    await sample.block();
    const wire = await sample.block();
    await sample.cancel();
    const text = wire.split("data: ")[1]!.trimEnd();
    const bytes = Math.max(new TextEncoder().encode(wire).length, 2 * text.length);
    const stale = createStream<{ n: string }>({ history, clock, limits: { bytes } });
    sender.publish("n", data);
    expect(() => stale.publish("n", data)).toThrow(RangeError);
    expect(history.head()).toEqual({ epoch: 1, seq: 9 });
  }
});

test("a delayed shared cut that cannot fit an empty queue sends one expiry before live events", async () => {
  for (const limits of [{ count: 1 }, { bytes: 120 }, { bytes: 1 }]) {
    const clock = fakeClock();
    const history = sharedHistory();
    const sender = createStream<{ n: number }>({ history, clock });
    const receiver = createStream<{ n: number }>({ history, clock, limits });
    const peer = read(receiver.respond(request()));
    await peer.block();
    const waiting = peer.block();
    sender.publish("n", 1);
    sender.publish("n", 2);
    receiver.refresh();
    expect(await waiting).toBe('id: 1:2\nevent: expired\ndata: {"head":{"epoch":1,"seq":2}}\n\n');
    receiver.refresh();
    if (limits.bytes !== 1) {
      sender.publish("n", 3);
      receiver.refresh();
      expect(await peer.change()).toMatchObject({ data: 3 });
    }
    await peer.cancel();
    expect(clock.pending()).toBe(0);
  }
});

test("a bad tail in shared history cannot leak a partial cut before a retry", async () => {
  const clock = fakeClock();
  const history = sharedHistory();
  let damaged: string | undefined;
  const feed = createStream<{ n: number }>({
    clock,
    history: {
      ...history,
      read(after, through) {
        if (damaged === undefined) return history.read(after, through);
        return [
          { event: "n", json: "1" },
          { event: "n", json: damaged },
        ];
      },
    },
  });
  const peer = read(feed.respond(request()));
  await peer.block();
  history.append({ event: "n", json: "1" });
  history.append({ event: "n", json: "2" });
  for (const json of ["2\n\nevent: forged", '2,"event":"other"']) {
    damaged = json;
    expect(() => feed.replay({ epoch: 1, seq: 0 })).toThrow(TypeError);
    expect(feed.refresh).toThrow(TypeError);
  }
  damaged = undefined;
  feed.refresh();
  for (const n of [1, 2]) expect(await peer.change()).toMatchObject({ data: n });
  await peer.cancel();
});

test("after a shared commit a failed local read still notifies peers and refresh recovers the cut", async () => {
  const clock = fakeClock();
  const history = sharedHistory();
  const unavailable = new Error("History read unavailable.");
  let offline = true,
    notices = 0;
  const feed = createStream<{ n: number }>({
    clock,
    history: {
      ...history,
      read(after, through) {
        if (offline) throw unavailable;
        return history.read(after, through);
      },
    },
    notify() {
      notices++;
    },
  });
  const peer = read(feed.respond(request()));
  await peer.block();
  history.append({ event: "n", json: "1" });
  let failure: unknown;
  try {
    feed.publish("n", 2);
  } catch (cause) {
    failure = cause;
  }
  expect(history.head().seq).toBe(2);
  expect(notices).toBe(1);
  if (!(failure instanceof Error)) throw new Error("Report the delivery failure.");
  expect(failure.message).toMatch(/SSE\.n was committed.*refresh/);
  expect(failure.cause).toBe(unavailable);
  offline = false;
  feed.refresh();
  feed.refresh();
  feed.publish("n", 3);
  for (const n of [1, 2, 3]) expect(await peer.change()).toMatchObject({ data: n });
  await peer.cancel();
  expect(clock.pending()).toBe(0);
});

test("an append failure sends no notice and a committed change reports both failed steps", async () => {
  const clock = fakeClock();
  const history = sharedHistory();
  const readError = new Error("History is offline.");
  const notifyError = new Error("Peer is offline.");
  let notices = 0;
  const feed = createStream<{ n: number }>({
    clock,
    history: {
      ...history,
      append(entry) {
        if (!history.head().seq) throw new Error("Append failed.");
        return history.append(entry);
      },
      read() {
        throw readError;
      },
    },
    notify() {
      notices++;
      throw notifyError;
    },
  });
  expect(() => feed.publish("n", 1)).toThrow("Append failed.");
  expect(notices).toBe(0);
  const peer = read(feed.respond(request()));
  history.append({ event: "n", json: "1" });
  try {
    feed.publish("n", 2);
    throw new Error("Report both failures.");
  } catch (failure) {
    if (!(failure instanceof AggregateError)) throw failure;
    expect(failure.message).toMatch(/committed.*refresh.*notification/);
    expect(failure.errors).toEqual([readError, notifyError]);
    expect(notices).toBe(1);
  } finally {
    await peer.cancel();
  }
});

test("shared commits are read once, even if a response opened before a delayed notification", async () => {
  const clock = fakeClock();
  const rows: Parameters<StreamStore["append"]>[0][] = [];
  const history: StreamStore = {
    head: () => ({ epoch: 2, seq: rows.length }),
    append(entry) {
      rows.push(entry);
      return this.head();
    },
    // The log only keeps the newest change. A reader that just resumed from 1 must
    // not inherit another connection's older cursor when the delayed notice arrives.
    read: (after, through) =>
      after.seq < rows.length - 1 ? "expired" : rows.slice(after.seq, through.seq),
  };
  const receiver = createStream<{ count: number }>({ clock, history });
  let notify = false;
  const sender = createStream<{ count: number }>({
    clock,
    history,
    notify() {
      if (notify) receiver.refresh();
    },
  });
  const first = read(receiver.respond(request()));
  sender.publish("count", 1);
  const second = read(receiver.respond(request("2:0")));
  notify = true;
  sender.publish("count", 2);
  receiver.refresh();
  receiver.publish("count", 3);
  for (const peer of [first, second]) {
    await peer.block();
    for (const n of [1, 2, 3]) expect(await peer.change()).toMatchObject({ data: n });
    await peer.cancel();
  }
  expect(clock.pending()).toBe(0);
});

test("a failed notification cannot undo or silently repeat a committed event", () => {
  const clock = fakeClock();
  expect(() => createStream({ clock, history: { epoch: 0, count: 1 }, notify() {} })).toThrow(
    "shared",
  );
  let seq = 0;
  const feed = createStream<{ count: number }>({
    clock,
    history: {
      head: () => ({ epoch: 0, seq }),
      append: () => ({ epoch: 0, seq: ++seq }),
      read: () => "expired",
    },
    notify(): unknown {
      if (seq === 1) throw new Error("The peer is unavailable.");
      return Promise.reject(new Error("The peer is unavailable."));
    },
  });
  for (const n of [1, 2]) {
    expect(() => feed.publish("count", n)).toThrow("SSE.count was committed");
    expect(seq).toBe(n);
  }
});

test("the fixed opening block cannot consume a one-event replay budget or hide expiry", async () => {
  const stream = createStream<{ x: number }>({
    clock: fakeClock(),
    history: { epoch: 0, count: 1 },
    limits: { count: 1 },
  });
  stream.publish("x", 1);
  const reader = read(stream.respond(request("0:0")));
  expect(await reader.block()).not.toContain("expired");
  expect(await reader.change()).toMatchObject({ data: 1 });
  await reader.cancel();
  const tiny = createStream<{ x: number }>({ clock: fakeClock(), limits: { bytes: 50 } });
  const behind = read(tiny.respond(request("malformed")));
  expect(await behind.block()).toContain("event: expired");
  await behind.cancel();
});

test("a filter that suppresses every event cannot postpone the next heartbeat", async () => {
  for (const rollback of [false, true]) {
    const clock = fakeClock([], 1000);
    const stream = createStream<{ x: number }>({ clock, heartbeatMs: 10 });
    const peer = read(stream.respond(request(), () => false));
    await peer.block();
    const next = peer.block();
    if (rollback) clock.jump(-100);
    else clock.advance(9);
    stream.publish("x", 1);
    await Promise.resolve();
    clock.advance(rollback ? 10 : 1);
    await Promise.resolve();
    await peer.cancel();
    expect(await next).toStartWith(":");
    expect(clock.pending()).toBe(0);
  }
});

test("a rejecting filter cannot feed itself indefinitely inside one pull", async () => {
  const clock = fakeClock();
  const feed = createStream<{ n: number }>({ clock, limits: { count: 3 } });
  let calls = 0;
  const reader = read(
    feed.respond(request(), () => {
      if (++calls === 10) return true;
      feed.publish("n", calls);
      return false;
    }),
  );
  await reader.block();
  feed.publish("n", 0);
  expect(await reader.block()).toBe("");
  expect(calls).toBe(3);
  expect(clock.pending()).toBe(0);
});

test("a promise from a shared store cannot certify a position or leave an unhandled rejection", async () => {
  const history = sharedHistory();
  const unavailable = () => Promise.reject(new Error("No store position."));
  // @ts-expect-error The store must return a position synchronously.
  const pendingHead: StreamStore = { ...history, head: unavailable };
  const issues: unknown[] = [];
  try {
    createStream({ history: pendingHead });
  } catch (cause) {
    issues.push(cause);
  }
  // @ts-expect-error An asynchronous append cannot report a commit synchronously.
  const pendingAppend: StreamStore = { ...history, append: unavailable };
  let notices = 0;
  const stream = createStream<{ n: number }>({ history: pendingAppend, notify: () => notices++ });
  try {
    stream.publish("n", 1);
  } catch (cause) {
    issues.push(cause);
  }
  await Promise.resolve();
  expect(notices).toBe(0);
  expect(issues).toHaveLength(2);
  for (const issue of issues) expect(issue).toBeInstanceOf(TypeError);
});

test("an asynchronous store read cannot turn a recoverable cut into an expiry", async () => {
  const clock = fakeClock();
  const history = sharedHistory();
  let asyncRead = true;
  const store: StreamStore = {
    ...history,
    // @ts-expect-error A shared store must finish each read synchronously.
    read(after, through) {
      const rows = history.read(after, through);
      return asyncRead ? Promise.resolve(rows) : rows;
    },
  };
  const feed = createStream<{ n: number }>({ clock, history: store });
  const peer = read(feed.respond(request()));
  await peer.block();
  history.append({ event: "n", json: "1" });
  expect(feed.refresh).toThrow("synchronously");
  asyncRead = false;
  feed.refresh();
  expect(await peer.change()).toMatchObject({ data: 1 });
  await peer.cancel();
  expect(clock.pending()).toBe(0);
});

test("a shared log with a missing tail cannot make a partial reply look current", async () => {
  const clock = fakeClock();
  const feed = createStream<{ note: string }>({
    clock,
    history: {
      head: () => ({ epoch: 0, seq: 2 }),
      append: () => {
        throw new Error("Do not publish during recovery.");
      },
      read: () => [{ event: "note", json: '"partial"' }],
    },
  });
  expect(feed.replay(0)).toBe("expired");
  const peer = read(feed.respond(request("0:0")));
  const block = await peer.block();
  expect(block).toContain("event: expired");
  expect(block).not.toContain("partial");
  await peer.cancel();
});
