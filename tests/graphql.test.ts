import { heapStats } from "bun:jsc";
import { expect, test } from "bun:test";
import { createClient, latest, type Problem } from "eventradio";
import { graphql, subscription, type GraphQLOptions } from "eventradio/graphql";
import { CloseCode } from "graphql-ws";
import { setup } from "./helper.js";
import { network } from "./wire.js";

const url = "wss://example.org/graphql";
const query = "subscription Count($room: ID!) { count(room: $room) }";
const ack = '{"type":"connection_ack"}';
const errors = [{ message: "Private room." }];
const next = (id: string, count: number) =>
  JSON.stringify({ type: "next", id, payload: { data: { count } } });

function message(frame: unknown): unknown {
  if (typeof frame !== "string") throw new Error("Expected a JSON text frame.");
  return JSON.parse(frame);
}

function count(raw: unknown) {
  if (!raw || typeof raw !== "object" || !("count" in raw) || typeof raw.count !== "number")
    throw new Error("Check the count field.");
  return { count: raw.count };
}

function partial(data: { count: number } | null) {
  return JSON.stringify({ type: "next", id: "1", payload: { data, errors } });
}

function fixture(
  options: GraphQLOptions = {},
  hooks: {
    decode?: typeof count;
    variables?: (room: string) => Record<string, unknown>;
    report?: (error: Problem) => void;
  } = {},
) {
  const time = setup();
  const { make, sockets } = network();
  const closes: (number | undefined)[] = [];
  const feed = graphql(
    url,
    {
      room: subscription(query, {
        variables: hooks.variables ?? ((room) => ({ room })),
        decode: latest(hooks.decode ?? count),
      }),
      total: subscription("subscription { count }", { decode: count }),
    },
    {
      make(url, protocols) {
        const socket = make(url, protocols);
        const close = socket.close.bind(socket);
        socket.close = (code?: number) => {
          closes.push(code);
          close();
        };
        return socket;
      },
      keepMs: 0,
      ...options,
    },
  );
  const live = createClient(
    { feed },
    {
      clock: time.clock,
      onError(error) {
        time.onError(error);
        hooks.report?.(error);
      },
    },
  );
  const { room, total } = live.events.feed;
  const seen: number[] = [];
  const a = room("A");
  const listen = () => a.on((v) => seen.push(v.count));
  const stop = listen();
  return {
    ...time,
    live,
    sockets,
    closes,
    a,
    room,
    total,
    seen,
    stop,
    listen,
    status: live.status.feed.getSnapshot,
    open() {
      const socket = sockets[0]!;
      socket.open();
      socket.message(ack);
      return socket;
    },
    end() {
      live.end();
      expect(time.clock.pending()).toBe(0);
    },
  };
}

test("one login gates shared subscriptions and only the last stop completes an operation", () => {
  const f = fixture({ connectionParams: () => ({ token: "first" }) });
  const socket = f.sockets[0]!;
  expect(socket.protocols).toEqual(["graphql-transport-ws"]);
  const off = f.a.value.subscribe(() => {});
  f.total.on(() => {});
  socket.open();
  expect(f.status().phase).toBe("connecting");
  expect(socket.sent).toEqual([
    JSON.stringify({ type: "connection_init", payload: { token: "first" } }),
  ]);
  socket.message(ack);
  expect(socket.sent.slice(1).map(message)).toEqual([
    { type: "subscribe", id: "1", payload: { query, variables: { room: "A" } } },
    { type: "subscribe", id: "2", payload: { query: "subscription { count }" } },
  ]);
  socket.message(next("2", 8));
  expect(f.total.value.getSnapshot()).toEqual({ count: 8 });
  expect(f.seen).toEqual([]);
  socket.message(next("1", 1));
  expect(f.seen).toEqual([1]);
  f.stop();
  expect(socket.sent).toHaveLength(3);
  off();
  off();
  expect(message(socket.sent[3])).toEqual({ type: "complete", id: "1" });
  f.listen();
  socket.message(next("1", 2));
  socket.message('{"type":"complete","id":"1"}');
  socket.message(next("01", 3));
  socket.message(next("3e0", 4));
  socket.message(next("constructor", 5));
  socket.message(next("3", 6));
  expect(f.seen).toEqual([1, 6]);
  expect(f.errors).toEqual([]);
  f.end();
});

test("an expired token refreshes before all live subscriptions return, still stale", () => {
  const refreshes: boolean[] = [];
  const f = fixture({
    connectionParams({ refresh }) {
      refreshes.push(refresh);
      return { token: refresh ? "new" : "old" };
    },
    close: (code) => (code === 4403 ? "refresh" : undefined),
  });
  const first = f.sockets[0]!;
  const b = f.room("B");
  b.on(() => {});
  first.open();
  first.message(ack);
  first.message(next("1", 1));
  expect(f.a.status.getSnapshot().freshness).toBe("current");
  const late = first.listeners.get("message")!;
  first.drop(4403);
  f.clock.advance(0);
  const second = f.sockets[1]!;
  second.open();
  expect(second.sent).toEqual([
    JSON.stringify({ type: "connection_init", payload: { token: "new" } }),
  ]);
  second.message(ack);
  expect(refreshes).toEqual([false, true]);
  expect(f.a.status.getSnapshot()).toMatchObject({
    phase: "active",
    freshness: "stale",
    losses: 1,
  });
  expect(second.sent.slice(1).map(message)).toEqual([
    { type: "subscribe", id: "3", payload: { query, variables: { room: "A" } } },
    { type: "subscribe", id: "4", payload: { query, variables: { room: "B" } } },
  ]);
  late({ data: next("3", 2) });
  second.message(next("4", 3));
  expect(b.value.getSnapshot()).toEqual({ count: 3 });
  second.message(next("3", 4));
  expect(f.seen).toEqual([1, 4]);
  expect(f.a.status.getSnapshot().freshness).toBe("current");
  second.drop(4403);
  f.clock.advance(0);
  expect(f.sockets).toHaveLength(2);
  expect(f.status().phase).toBe("waiting");
  f.end();
});

test("revoking an open connection clears every private value and stops reconnecting", () => {
  const f = fixture();
  const b = f.room("B");
  b.on(() => {});
  const socket = f.open();
  socket.message(next("1", 4));
  socket.message(next("2", 5));
  expect(b.value.getSnapshot()).toEqual({ count: 5 });
  socket.error();
  socket.drop(4403);
  for (const room of [f.a, b]) {
    expect(room.value.getSnapshot()).toBeUndefined();
    expect(room.status.getSnapshot().phase).toBe("refused");
  }
  f.listen();
  f.clock.advance(60000);
  expect(f.sockets).toHaveLength(1);
  expect(f.errors).toHaveLength(1);
  expect(f.errors[0]).toMatchObject({ source: "feed", code: "refused" });
  expect(f.errors[0]?.event).toBeUndefined();
  f.end();
});

test("a token refresh override leaves unrelated close codes alone and can refuse before opening", () => {
  const close = (code: number) => (code === 4403 ? "refresh" : undefined);
  const failed = fixture({ close });
  failed.sockets[0]!.drop(4401);
  expect(failed.status().phase).toBe("refused");
  failed.end();

  const f = fixture({
    close,
    connectionParams: ({ refresh }) => (refresh ? "refused" : { token: "expired" }),
  });
  f.sockets[0]!.drop(4403);
  f.clock.advance(0);
  expect(f.sockets).toHaveLength(1);
  expect(f.status().phase).toBe("refused");
  f.end();
});

test("GraphQL keeps an inherited socket factory when classifying closes", () => {
  const { make, sockets } = network();
  class Options {
    #make = make;
    make(url: string, protocols?: string[]) {
      return this.#make(url, protocols);
    }
  }
  const time = setup();
  const feed = graphql("wss://[", { total: subscription(query, { decode: count }) }, new Options());
  const live = createClient({ feed }, time);
  live.events.feed.total.on(() => {});
  expect(sockets).toHaveLength(1);
  const socket = sockets[0]!;
  socket.open();
  socket.message(ack);
  socket.drop(4403);
  expect(live.status.feed.getSnapshot().phase).toBe("refused");
  live.end();
});

test("pings do not extend the login deadline and a late acknowledgement cannot release joins", () => {
  const f = fixture({ connectTimeoutMs: 10 });
  const socket = f.sockets[0]!;
  socket.open();
  const late = socket.listeners.get("message")!;
  f.clock.advance(9);
  socket.message('{"type":"ping"}');
  f.clock.jump(1);
  late({ data: ack });
  expect(socket.sent).toEqual(['{"type":"connection_init"}', '{"type":"pong"}']);
  expect(f.status()).toMatchObject({ phase: "waiting", ready: 0 });
  expect(f.errors.map((p) => p.code)).toEqual(["timeout"]);
  f.end();
});

test("an invalid acknowledgement cannot release private subscription variables", () => {
  const f = fixture();
  const socket = f.sockets[0]!;
  socket.open();
  socket.message('{"type":"connection_ack","payload":[]}');
  expect(socket.sent).toEqual(['{"type":"connection_init"}']);
  expect(f.closes).toEqual([4400]);
  expect(f.status()).toMatchObject({ ready: 0, phase: "waiting" });
  f.end();
});

test("an acknowledgement before open cannot authorize the next connection_init", () => {
  const f = fixture();
  const socket = f.sockets[0]!;
  socket.message(ack);
  socket.open();
  expect(socket.sent).toEqual(['{"type":"connection_init"}']);
  expect(f.status()).toMatchObject({ phase: "connecting", ready: 0 });
  socket.message(ack);
  expect(message(socket.sent[1])).toMatchObject({ type: "subscribe", id: "1" });
  f.end();
});

for (const fail of [false, true]) {
  test(`a reply inside subscribe waits for the write to ${fail ? "fail" : "succeed"}`, () => {
    const f = fixture();
    const socket = f.sockets[0]!;
    const send = socket.send.bind(socket);
    const cause = new Error("Write failed.");
    const during: number[] = [];
    socket.send = (frame) => {
      send(frame);
      if (socket.sent.length === 1) socket.message(ack);
      else if (socket.sent.length === 2) {
        socket.message(next("1", 1));
        socket.message(next("1", 2));
        during.push(...f.seen);
        if (fail) throw cause;
      }
    };
    socket.open();
    expect(during).toEqual([]);
    expect(f.seen).toEqual(fail ? [] : [1, 2]);
    expect(f.a.status.getSnapshot().phase).toBe(fail ? "waiting" : "active");
    expect(f.errors.map((p) => p.cause)).toEqual(fail ? [cause] : []);
    f.end();
  });
}

test("a reply that expires during the subscribe write never reaches the decoder", () => {
  const f = fixture({ limits: { bytes: 2048, count: 2, ageMs: 5 } });
  const socket = f.sockets[0]!;
  socket.open();
  socket.send = () => {
    socket.message(next("1", 1));
    f.clock.jump(5);
  };
  socket.message(ack);
  expect(f.seen).toEqual([]);
  expect(f.errors.map((p) => p.code)).toEqual(["overflow"]);
  f.end();
});

for (const failure of ["variables", "serialization"]) {
  test(`a local ${failure} failure retries only the unwritten subscription`, () => {
    const cause = new Error("Invalid local key.");
    let attempts = 0;
    const f = fixture(
      { keepMs: 100 },
      {
        variables(room) {
          if (room !== "B" || ++attempts > 1) return { room };
          if (failure === "variables") throw cause;
          return {
            toJSON() {
              throw cause;
            },
          };
        },
      },
    );
    const socket = f.open();
    socket.message(next("1", 1));
    const other = f.room("B");
    other.on(() => {});
    expect(f.errors).toMatchObject([{ code: "adapter", source: "feed", event: "room", cause }]);
    expect(f.errors[0]?.cause).toBe(cause);
    f.clock.advance(124);
    expect(socket.sent).toHaveLength(2);
    expect(f.sockets).toHaveLength(1);
    expect(f.status().phase).toBe("open");
    socket.message(next("1", 2));
    expect(f.seen).toEqual([1, 2]);
    expect(f.a.status.getSnapshot().losses).toBe(0);
    f.clock.advance(1);
    expect(message(socket.sent[2])).toMatchObject({ type: "subscribe", id: "3" });
    socket.message(next("3", 3));
    expect(other.value.getSnapshot()).toEqual({ count: 3 });
    f.end();
  });
}

test("a join deadline that expires while deriving variables does not rebuild the socket", () => {
  const f = fixture(
    { joinTimeoutMs: 5 },
    {
      variables(room) {
        if (room === "B") f.clock.jump(5);
        return { room };
      },
    },
  );
  const socket = f.open();
  f.room("B").on(() => {});
  expect(f.errors.map((p) => p.code)).toEqual(["timeout"]);
  expect(f.status().phase).toBe("open");
  expect(socket.sent).toHaveLength(2);
  socket.message(next("1", 2));
  expect(f.seen).toEqual([2]);
  f.end();
});

test("ending a session fences a pending token before any socket opens", async () => {
  const pending = Promise.withResolvers<{ token: string }>();
  let signal: AbortSignal | undefined;
  const f = fixture({
    connectionParams: (request) => {
      signal = request.signal;
      return pending.promise;
    },
  });
  f.end();
  expect(signal?.aborted).toBe(true);
  pending.resolve({ token: "late" });
  await pending.promise;
  await Promise.resolve();
  expect(f.sockets).toEqual([]);
});

test("operation errors, completion and partial results affect only the addressed subscription", () => {
  const f = fixture();
  const b = f.room("B");
  b.on(() => {});
  f.total.on(() => {});
  const socket = f.open();
  socket.message(next("1", 42));
  socket.message(JSON.stringify({ type: "error", id: "1", payload: errors }));
  socket.message('{"type":"complete","id":"2"}');
  expect(f.a.status.getSnapshot().phase).toBe("refused");
  expect(f.a.value.getSnapshot()).toBeUndefined();
  expect(b.status.getSnapshot().phase).toBe("ended");
  expect(f.errors).toMatchObject([
    { source: "feed", event: "room", code: "refused", cause: errors },
  ]);
  socket.message(next("2", 4));
  socket.message(
    JSON.stringify({ type: "next", id: "3", payload: { errors, data: { count: 12 } } }),
  );
  expect(f.total.value.getSnapshot()).toEqual({ count: 12 });
  expect(f.errors[1]).toMatchObject({ event: "total", cause: errors });
  socket.message(next("3", 17));
  expect(f.total.value.getSnapshot()).toEqual({ count: 17 });
  expect(f.status().phase).toBe("open");
  expect(socket.sent).toHaveLength(4);
  socket.drop();
  f.clock.advance(125);
  const again = f.sockets[1]!;
  again.open();
  again.message(ack);
  expect(again.sent).toHaveLength(2);
  again.message('{"type":"complete","id":"4"}');
  expect(f.status().phase).toBe("idle");
  expect(again.closes).toBe(1);
  f.end();
});

test("a partial result cannot follow a listener into a new join after its error is reported", () => {
  const f = fixture();
  f.total.on(() => {});
  const socket = f.open();
  socket.message(next("1", 1));
  f.a.status.subscribe(() => {
    if (f.a.status.getSnapshot().freshness !== "stale") return;
    f.stop();
    f.listen();
  });
  socket.message(partial({ count: 2 }));
  expect(f.errors).toMatchObject([{ code: "decode", event: "room", cause: errors }]);
  expect(f.a.value.getSnapshot()).toBeUndefined();
  expect(socket.sent.slice(-2).map(message)).toMatchObject([
    { type: "complete", id: "1" },
    { type: "subscribe", id: "3" },
  ]);
  socket.message(next("3", 3));
  expect(f.seen).toEqual([1, 3]);
  f.end();
});

test("an execution error without data breaks coverage but the same operation can recover", () => {
  const f = fixture();
  const socket = f.open();
  for (const count of [1, 2]) {
    socket.message(next("1", count));
    expect(f.a.status.getSnapshot().freshness).toBe("current");
    socket.message(partial(null));
    expect(f.a.status.getSnapshot()).toMatchObject({
      phase: "active",
      freshness: "stale",
      losses: count,
    });
  }
  expect(f.seen).toEqual([1, 2]);
  expect(f.errors.map((e) => e.cause)).toEqual([errors, errors]);
  expect(socket.sent).toHaveLength(2);
  f.end();
});

test("a result sent by the error reporter follows the whole partial result", () => {
  const f = fixture({}, { report: () => socket.message(next("1", 2)) });
  const socket = f.open();
  socket.message(partial({ count: 1 }));
  expect(f.errors.map((p) => p.cause)).toEqual([errors]);
  expect(f.seen).toEqual([1, 2]);
  expect(f.a.value.getSnapshot()).toEqual({ count: 2 });
  f.end();
});

test("an error without data received during decoding invalidates that sample", () => {
  const f = fixture(
    {},
    {
      decode(raw) {
        socket.message(partial(null));
        return count(raw);
      },
    },
  );
  const socket = f.open();
  socket.message(next("1", 1));
  expect(f.seen).toEqual([1]);
  expect(f.errors.map((p) => p.cause)).toEqual([errors]);
  expect(f.a.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  f.end();
});

test("a partial result counts as incoming traffic before the error reporter runs", () => {
  const f = fixture({ silenceMs: 10 }, { report: () => f.clock.jump(1) });
  const socket = f.open();
  f.clock.advance(9);
  socket.message(partial({ count: 1 }));
  expect(f.status().phase).toBe("open");
  expect(f.seen).toEqual([1]);
  f.end();
});

test("time in the error reporter counts against the result's delivery deadline", () => {
  let decodes = 0;
  const f = fixture(
    { limits: { count: 3, bytes: 2048, ageMs: 5 } },
    {
      report: () => f.clock.jump(5),
      decode(raw) {
        decodes++;
        return count(raw);
      },
    },
  );
  f.open().message(partial({ count: 1 }));
  expect(f.seen).toEqual([]);
  expect(decodes).toBe(0);
  expect(f.errors.map((p) => p.code)).toEqual(["decode", "overflow"]);
  f.end();
});

test("a partial result occupies one slot and charges the entire frame during reporting", () => {
  const first = partial({ count: 1 });
  const later = partial({ count: 2 });
  const bytes = (first.length + later.length) * 3;
  for (const limit of [bytes, bytes - 1]) {
    const f = fixture(
      { limits: { count: 2, bytes: limit, ageMs: 50 } },
      {
        report: () => {
          if (f.errors.length === 1) socket.message(later);
        },
      },
    );
    const socket = f.open();
    socket.message(first);
    expect(f.seen).toEqual(limit === bytes ? [1, 2] : []);
    expect(f.a.status.getSnapshot().phase).toBe(limit === bytes ? "active" : "waiting");
    f.end();
  }
});

for (const held of [true, false]) {
  test(`a partial result stays with its original ${held ? "hold" : "listener"} during remount`, () => {
    const f = fixture({ keepMs: 100 });
    const socket = f.open();
    socket.message(next("1", 1));
    if (held) f.stop();
    const later: number[] = [];
    f.a.status.subscribe(() => {
      if (f.a.status.getSnapshot().freshness !== "stale") return;
      f.stop();
      f.a.on(({ count }) => later.push(count));
    });
    socket.message(partial({ count: 2 }));
    expect(f.a.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
    socket.message(next("1", 3));
    expect(later).toEqual([3]);
    expect(f.seen).toEqual([1]);
    expect(socket.sent).toHaveLength(2);
    f.end();
  });
}

test("a partial result with no listener breaks held coverage just once", () => {
  const f = fixture({ keepMs: 100 });
  const socket = f.open();
  f.stop();
  socket.message(partial({ count: 2 }));
  expect(f.a.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  expect(f.a.value.getSnapshot()).toBeUndefined();
  f.end();
});

function retained() {
  Bun.gc(true);
  return heapStats().objectTypeCounts.Uint32Array ?? 0;
}

for (const type of ["complete", "error"]) {
  const phase = type === "error" ? "refused" : "ended";
  const finish = (id: string) =>
    JSON.stringify({ type, id, ...(type === "error" && { payload: errors }) });

  test(`a remote ${type} follows prior results even when received inside a listener`, () => {
    const f = fixture();
    const socket = f.open();
    f.a.on(({ count }) => {
      if (count !== 1) return;
      socket.message(next("1", 2));
      socket.message(finish("1"));
      socket.message(next("1", 3));
    });
    socket.message(next("1", 1));
    expect(f.seen).toEqual([1, 2]);
    expect(f.a.status.getSnapshot().phase).toBe(phase);
    f.end();
  });

  test(`stopping and immediately listening again cannot cancel a queued ${type}`, () => {
    const f = fixture({ keepMs: 100 });
    const socket = f.open();
    const stop = f.total.on(() => {
      socket.message(finish("2"));
      stop();
      f.total.on(() => {});
    });
    socket.message(next("2", 1));
    f.clock.advance(60000);
    expect(f.total.status.getSnapshot().phase).toBe(phase);
    expect(f.errors.map((p) => p.cause)).toEqual(type === "error" ? [errors] : []);
    expect(socket.sent).toHaveLength(3);
    socket.message(next("1", 2));
    expect(f.seen).toEqual([2]);
    f.end();
  });

  test(`a failed decoder cannot cancel a pending ${type} and start the operation again`, () => {
    const cause = new Error("Invalid count.");
    const f = fixture(
      {},
      {
        decode() {
          socket.message(finish("1"));
          throw cause;
        },
      },
    );
    const socket = f.open();
    socket.message(next("1", 1));
    f.clock.advance(125);
    expect(f.a.status.getSnapshot().phase).toBe(phase);
    expect(f.errors.map((p) => p.cause)).toContain(cause);
    expect(f.errors.some((p) => p.code === "refused")).toBe(type === "error");
    expect(socket.sent).toHaveLength(2);
    f.end();
  });

  test(`a remote ${type} frees event handler captures before the caller stops listening`, async () => {
    const f = fixture();
    const socket = f.open();
    const before = retained();
    const stops = Array.from({ length: 128 }, () => {
      const cache = new Uint32Array(64);
      return f.a.on(({ count }) => {
        cache[0] = count;
      });
    });
    socket.message(next("1", 1));
    expect(retained() - before).toBeGreaterThan(120);
    socket.message(finish("1"));
    expect(f.a.status.getSnapshot().phase).toBe(phase);
    // The collector can still see the finished walk on the stack until this turn ends.
    await Bun.sleep(0);
    expect(retained() - before).toBeLessThan(8);
    for (const stop of stops) {
      stop();
      stop();
    }
    expect(f.a.status.getSnapshot().phase).toBe(phase);
    f.stop();
    expect(f.a.status.getSnapshot().phase).toBe(type === "error" ? "refused" : "idle");
    f.end();
  });
}

test("a server ping gets its payload back before login, but only a pong answers a client ping", () => {
  const f = fixture({ heartbeatMs: 5, answerTimeoutMs: 3 });
  const socket = f.sockets[0]!;
  socket.open();
  socket.message('{"type":"ping","payload":{"n":1}}');
  expect(message(socket.sent[1])).toEqual({ type: "pong", payload: { n: 1 } });
  socket.message('{"type":"pong"}');
  socket.message(ack);
  f.clock.advance(5);
  expect(socket.sent.at(-1)).toBe('{"type":"ping"}');
  f.clock.advance(2);
  socket.message('{"type":"pong"}');
  f.clock.advance(3);
  expect(socket.sent.filter((s) => s === '{"type":"ping"}')).toHaveLength(2);
  socket.message('{"type":"ping"}');
  expect(socket.sent.at(-1)).toBe('{"type":"pong"}');
  socket.message(next("1", 1));
  f.clock.advance(3);
  expect(f.errors.map((p) => p.code)).toEqual(["timeout"]);
  expect(f.status().phase).toBe("waiting");
  f.end();
});

const fatal = [
  CloseCode.BadResponse,
  CloseCode.InternalClientError,
  CloseCode.BadRequest,
  CloseCode.Unauthorized,
  CloseCode.Forbidden,
  CloseCode.SubprotocolNotAcceptable,
  CloseCode.SubscriberAlreadyExists,
  CloseCode.TooManyInitialisationRequests,
  CloseCode.InternalServerError,
];
for (const code of [
  1000,
  1001,
  1002,
  1003,
  1005,
  1006,
  1007,
  1008,
  1009,
  1010,
  1011,
  1012,
  1013,
  1014,
  1015,
  4000,
  4499,
  ...Object.values(CloseCode).filter((n) => typeof n === "number"),
]) {
  const refused =
    fatal.includes(code) || [1002, 1003, 1007, 1008, 1009, 1010, 1011, 1015].includes(code);
  test(`close ${code} ${refused ? "stops this source" : "retries while listeners remain"}`, () => {
    const f = fixture();
    const socket = f.sockets[0]!;
    socket.open();
    socket.drop(code);
    expect(f.status().phase).toBe(refused ? "refused" : "waiting");
    expect(f.a.status.getSnapshot().phase).toBe(refused ? "refused" : "waiting");
    f.clock.advance(125);
    expect(f.sockets).toHaveLength(refused ? 1 : 2);
    f.end();
  });
}

test("invalid or unknown message formats cannot forge a result or deny a subscription", () => {
  for (const frame of [
    new ArrayBuffer(1),
    "not JSON",
    "null",
    "[]",
    "{}",
    ack,
    '{"type":"ka"}',
    '{"type":"connection_init"}',
    '{"type":"subscribe"}',
    '{"type":"ping","payload":[]}',
    '{"type":"pong","payload":true}',
    '{"type":"next","id":1,"payload":{"data":{"count":1}}}',
    '{"type":"next","id":"1","payload":null}',
    '{"type":"next","id":"1","payload":{}}',
    '{"type":"next","id":"1","payload":{"data":[],"errors":[]}}',
    '{"type":"next","id":"1","payload":{"data":{"count":1},"extensions":[]}}',
    '{"type":"next","id":"1","payload":{"data":{"count":1},"errors":[null]}}',
    '{"type":"error","id":"1","payload":[]}',
    '{"type":"error","id":"1","payload":[{"message":5}]}',
    '{"type":"complete","id":""}',
    '{"type":"complete","id":["1"]}',
  ]) {
    const f = fixture();
    const socket = f.sockets[0]!;
    socket.open();
    socket.message(ack);
    socket.message(frame);
    const label = typeof frame === "string" ? frame : "binary";
    expect(f.closes, label).toEqual([4400]);
    expect(
      f.errors.map((e) => e.code),
      label,
    ).toEqual(["decode"]);
    expect(f.seen).toEqual([]);
    expect(f.status().phase).toBe("waiting");
    f.end();
  }
});

test("only well-formed GraphQL errors can deny a subscription or accompany a result", () => {
  const location = { line: 1, column: 8 };
  for (const fields of [
    { path: 42 },
    { path: ["rooms", -1] },
    { path: ["rooms", 0.5] },
    { path: [null] },
    { locations: location },
    { locations: [null] },
    { locations: [{ line: 1 }] },
    { locations: [{ ...location, column: 0 }] },
    { locations: [{ ...location, line: 0.5 }] },
    { extensions: [] },
    { extensions: null },
  ]) {
    const issues = [{ message: "Invalid field.", ...fields }];
    for (const type of ["error", "next"]) {
      const f = fixture();
      const payload = type === "error" ? issues : { errors: issues, data: { count: 1 } };
      f.open().message(JSON.stringify({ type, id: "1", payload }));
      expect(f.closes).toEqual([4400]);
      expect(f.seen).toEqual([]);
      expect(f.a.status.getSnapshot().phase).toBe("waiting");
      expect(f.errors.map((p) => p.code)).toEqual(["decode"]);
      f.end();
    }
  }
  const f = fixture();
  const issues = [
    {
      message: "Invalid field.",
      path: ["rooms", 0],
      locations: [location],
      extensions: { code: "PRIVATE" },
    },
  ];
  const payload = { errors: issues, data: { count: 1 } };
  f.open().message(JSON.stringify({ type: "next", id: "1", payload }));
  expect(f.seen).toEqual([1]);
  expect(f.errors.map((p) => p.cause)).toEqual([issues]);
  f.end();
});

test("a failed pong write retries the transport without blaming the server's message", () => {
  const f = fixture();
  const socket = f.open();
  const cause = new Error("The socket is closed.");
  socket.send = () => {
    throw cause;
  };
  socket.message('{"type":"ping"}');
  expect(f.errors).toMatchObject([{ source: "feed", code: "transport", cause }]);
  expect(f.status().phase).toBe("waiting");
  f.end();
});

test("a normal client shutdown sends the protocol's normal closure code", () => {
  const f = fixture();
  f.open();
  f.end();
  expect(f.closes).toEqual([1000]);
});

test("an early result never crosses the login barrier, and queued replies count against the limit", () => {
  const f = fixture({ limits: { bytes: 600, count: 8, ageMs: 100 } });
  const first = f.sockets[0]!;
  first.open();
  first.message(next("1", 0));
  first.message(ack);
  f.clock.advance(125);
  const second = f.sockets[1]!;
  second.open();
  second.bufferedAmount = 590;
  second.message('{"type":"ping"}');
  expect(f.errors.map((p) => p.code)).toEqual(["decode", "overflow"]);
  expect(f.seen).toEqual([]);
  f.end();
});

test("ending the session while building variables prevents their serialization", () => {
  let reads = 0;
  const f = fixture(
    {},
    {
      variables() {
        f.live.end();
        return { toJSON: () => ++reads };
      },
    },
  );
  const socket = f.open();
  expect(reads).toBe(0);
  expect(socket.sent).toHaveLength(1);
  f.end();
});
