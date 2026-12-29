import { expect, test } from "bun:test";
import {
  createClient,
  keyed,
  latest,
  type Limits,
  type Policy,
  type Stop,
  type TraceEntry,
} from "eventradio";
import { ordered } from "eventradio/ordered";
import { socketIO, type SocketAcks } from "eventradio/socket-io";
import { faults, record } from "eventradio/testing";
import { tabs } from "eventradio/tabs";
import { serveWorker } from "eventradio/worker";
import { setup } from "./helper.js";
import { Peer } from "./socket-io-peer.js";

type Room = NonNullable<ReturnType<NonNullable<SocketAcks["room"]>>>;
const select: NonNullable<SocketAcks["room"]> = ({ event, key }) =>
  event !== "line"
    ? undefined
    : {
        join: ["enter", key],
        leave: ["exit", key],
        classifyJoin: ([value]) =>
          value === "yes" ? "joined" : value === "no" ? "denied" : "retryable",
        acceptLeave: ([value]) => value === true,
      };
function writes(peer: Peer, name = "enter", key = "secret-a") {
  return peer.writes.filter((frame) => frame[0] === name && frame[1] === key);
}
function reply(peer: Peer, name = "enter", key = "secret-a", index = 0) {
  const answer = writes(peer, name, key)[index]?.at(-1);
  if (typeof answer !== "function") throw new Error("Missing room callback");
  return (...args: unknown[]) => {
    Reflect.apply(answer, undefined, args);
  };
}
function desk(extra: Partial<Room> = {}, sourceLimits?: Partial<Limits>, first = new Peer()) {
  const time = setup();
  const peers: Peer[] = [];
  const traces: TraceEntry[] = [];
  const decoded: unknown[] = [];
  const feed = socketIO(
    () => {
      const peer = peers.length ? new Peer() : first;
      peers.push(peer);
      return peer;
    },
    {
      line: keyed(
        latest((raw) => {
          decoded.push(raw);
          return Number(raw);
        }),
      ),
      queue: Number,
    },
    {
      bytes: ([, , data]) => (typeof data === "string" ? data.length : 1),
      joinTimeoutMs: 20,
      answerTimeoutMs: 5,
      stableMs: 10,
      keepMs: 0,
      ...(sourceLimits && { limits: sourceLimits }),
      protocol: {
        read: ([name, key, data]) =>
          name === "ok"
            ? { type: "joined", event: "line", key: String(key) }
            : name === "queue"
              ? { event: name, data: key }
              : { event: "line", key: String(key), data },
      },
      acks: {
        room(route) {
          const spec = select(route);
          return spec && (route.key === "b" ? spec : { ...spec, ...extra });
        },
      },
    },
  );
  const live = createClient(
    { feed },
    {
      ...time,
      trace(entry) {
        traces.push(entry);
      },
    },
  );
  const { line, queue } = live.events.feed;
  const a = line("secret-a"),
    b = line("b");
  const seen: number[] = [],
    other: number[] = [],
    tasks: number[] = [];
  queue.on((n) => tasks.push(n));
  b.on((n) => other.push(n));
  const watch = a.status.subscribe(() => {});
  const listen = () => a.on((n) => seen.push(n));
  const stop = listen();
  const peer = peers[0]!;
  peer.up();
  reply(peer, "enter", "b")(null, "yes");
  const status = live.status.feed.getSnapshot;
  const health = a.status.getSnapshot;
  function isolated() {
    peer.incoming("line", "b", 9);
    peer.incoming("queue", 11);
    expect(other).toEqual([9]);
    expect(tasks).toEqual([11]);
    expect(status()).toEqual({ phase: "open", ready: 1, failures: 0, retryAt: null });
    for (const channel of [b, queue])
      expect(channel.status.getSnapshot()).toMatchObject({ phase: "active", losses: 0 });
    expect(peers).toHaveLength(1);
  }
  function end() {
    watch();
    live.end();
    expect(time.clock.pending()).toBe(0);
  }
  return {
    ...time,
    peer,
    peers,
    live,
    a,
    b,
    queue,
    seen,
    other,
    tasks,
    health,
    status,
    stop,
    listen,
    end,
    isolated,
    decoded,
    traces,
  };
}

test("join holds raw data in order, ignores in-band answers and drains through reentry", () => {
  const { peer, a, health, decoded, seen, isolated, end } = desk();
  const ack = reply(peer);
  peer.incoming("line", "secret-a", 1);
  peer.incoming("ok", "secret-a");
  peer.incoming("line", "secret-a", 2);
  expect(decoded).toEqual([]);
  expect(health().phase).toBe("joining");
  a.on((n) => {
    if (n === 1) peer.incoming("line", "secret-a", 3);
    throw new Error("listener");
  });
  ack(null, "yes");
  ack(null, "no");
  expect(seen).toEqual([1, 2, 3]);
  expect(decoded).toEqual([1, 2, 3]);
  expect(health().phase).toBe("active");
  isolated();
  end();
});

for (const kind of [
  "timeout",
  "error",
  "bad",
  "denied",
  "count",
  "bytes",
  "age",
  "sleep",
  "throw",
  "promise",
  "source count",
  "invalid frame",
]) {
  test(`room ${kind} parks without losses on its neighbours`, async () => {
    const extra: Partial<Room> =
      kind === "throw"
        ? {
            classifyJoin() {
              throw new Error("private answer");
            },
          }
        : kind === "promise"
          ? { classifyJoin: () => Promise.reject(new Error("private answer")) as never }
          : kind === "invalid frame"
            ? { leave: ["disconnect"] }
            : {
                limits: {
                  count: kind === "source count" ? 10 : kind === "bytes" ? 3 : 1,
                  bytes: 100,
                  ageMs: kind === "age" ? 10 : 100,
                },
              };
    const { peer, health, clock, seen, isolated, end, errors, traces, live } = desk(
      extra,
      kind === "source count" ? { count: 2 } : undefined,
    );
    const ack = kind === "invalid frame" ? undefined : reply(peer);
    peer.incoming("line", "secret-a", 1);
    if (kind === "count" || kind === "source count") {
      peer.incoming("line", "secret-a", 2);
      if (kind === "source count") peer.incoming("line", "secret-a", 3);
    } else if (kind === "bytes") peer.incoming("line", "secret-a", "private message".repeat(20));
    else if (kind === "timeout") clock.advance(20);
    else if (kind === "sleep") {
      clock.jump(20);
      ack?.(null, "yes");
    } else if (kind === "age") {
      clock.jump(10);
      live.resume();
    } else
      ack?.(
        kind === "error" ? new Error("private answer") : null,
        kind === "denied" ? "no" : "private answer",
      );
    await Promise.resolve();
    ack?.(null, "yes");
    expect(health()).toMatchObject({
      phase: "waiting",
      joinFailure: kind === "denied" ? "denied" : "retryable",
      losses: kind === "denied" ? 0 : 1,
    });
    clock.advance(10000);
    expect(writes(peer)).toHaveLength(kind === "invalid frame" ? 0 : 1);
    expect(seen).toEqual([]);
    if (kind === "throw" || kind === "promise")
      expect(errors.map((p) => p.code)).toContain("listener");
    if (kind === "invalid frame") expect(String(errors[0]?.cause)).toContain("acks.room");
    else expect(errors.every((problem) => problem.cause === undefined)).toBe(true);
    expect(JSON.stringify([errors, traces, health()])).not.toMatch(/private|secret-a/);
    isolated();
    end();
  });
}

test("a new opening waits for cleanup, ignores late answers and clears failure", () => {
  const { stop, listen, peer, health, seen, isolated, end } = desk();
  const old = reply(peer);
  stop();
  const leave = reply(peer, "exit");
  listen();
  expect(writes(peer)).toHaveLength(1);
  peer.incoming("line", "secret-a", 0);
  leave(null, true);
  old(null, "yes");
  leave(null, true);
  peer.incoming("line", "secret-a", 1);
  expect(seen).toEqual([]);
  reply(peer, "enter", "secret-a", 1)(null, "yes");
  expect(seen).toEqual([1]);
  expect(health().joinFailure).toBeUndefined();
  isolated();
  end();
});

test("only one cleanup retry, no join on an uncertain leave", () => {
  const { peer, stop, listen, clock, health, isolated, end } = desk();
  reply(peer)(null, "yes");
  stop();
  listen();
  const old = reply(peer, "exit");
  clock.advance(5);
  expect(writes(peer, "exit")).toHaveLength(2);
  old(null, true);
  reply(peer, "exit", "secret-a", 1)(null, false);
  expect(health().joinFailure).toBe("retryable");
  clock.advance(100);
  expect(writes(peer, "exit")).toHaveLength(2);
  expect(writes(peer)).toHaveLength(1);
  isolated();
  end();
});

for (const denied of [true, false])
  test(`a reconnect respects denial ${denied} and a status watcher is not demand`, () => {
    const { peer, peers, clock, health, stop, listen, status, end } = desk();
    reply(peer)(null, denied ? "no" : "bad");
    peer.down();
    clock.advance(125);
    const next = peers[1]!;
    next.up();
    expect(writes(next)).toHaveLength(denied ? 0 : 1);
    if (denied) {
      expect(health().joinFailure).toBe("denied");
      stop();
      listen();
    }
    expect(health().joinFailure).toBeUndefined();
    reply(next)(null, "no");
    reply(next, "enter", "b")(null, "yes");
    next.incoming("queue", 1);
    clock.advance(10);
    expect(status().failures).toBe(0);
    end();
  });

test("a denial on reconnect erases the last value before observers run", () => {
  const { peer, peers, a, health, clock, live, end } = desk();
  const changes: unknown[] = [];
  a.value.subscribe(() => changes.push([a.value.getSnapshot(), health().freshness]));
  reply(peer)(null, "yes");
  peer.incoming("line", "secret-a", 7);
  peer.down();
  expect(a.value.getSnapshot()).toBe(7);
  clock.advance(125);
  const next = peers[1]!;
  next.up();
  next.incoming("line", "secret-a", 8);
  reply(next)(null, "no");
  expect(changes).toEqual([
    [7, "current"],
    [undefined, "unknown"],
  ]);
  expect(health()).toMatchObject({ phase: "waiting", joinFailure: "denied", losses: 1 });
  live.pause();
  live.resume();
  peers[2]!.up();
  expect(writes(peers[2]!)).toHaveLength(0);
  expect(a.value.getSnapshot()).toBeUndefined();
  expect(health().freshness).toBe("unknown");
  end();
});

test("a denied first join cannot restore a saved pair on a later opening", async () => {
  const time = setup();
  const peer = new Peer();
  const line = keyed(
    ordered({
      mode: "dense",
      decode: Number,
      position: (n) => n,
      seed: () => ({ at: 1, state: 7 }),
      snapshot: () => Promise.resolve(8),
      readSnapshot: (raw) => ({ at: 1, state: Number(raw) }),
      apply: (total, n) => total + n,
    }),
  );
  const feed = socketIO(() => peer, { line, queue: Number }, { acks: { room: select } });
  const live = createClient({ feed }, time);
  live.events.feed.queue.on(() => {});
  const a = live.events.feed.line("secret-a");
  const stop = a.on(() => {});
  peer.up();
  reply(peer)(null, "no");
  stop();
  a.on(() => {});
  reply(peer, "enter", "secret-a", 1)(null, "yes");
  expect(a.value.getSnapshot()).toBeUndefined();
  await Promise.resolve();
  expect(a.value.getSnapshot()).toEqual({ at: 1, state: 8 });
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("room mode refuses borrowed, shared and worker hosts before opening", () => {
  const peer = new Peer();
  let calls = 0;
  const options = { acks: { room: select } };
  expect(() => socketIO(peer, { line: Number }, options)).toThrow(/acks.room/);
  const feed = socketIO(
    () => {
      calls++;
      return peer;
    },
    { line: Number },
    options,
  );
  expect(() => tabs(feed, { name: "rooms" })).toThrow(/acks.room/);
  expect(() => serveWorker({ feed })).toThrow(/acks.room/);
  expect(calls).toBe(0);
});

test("a listener can replace a room while draining without forwarding the tail", () => {
  const { peer, a, stop, listen, seen, isolated, end } = desk();
  const detach = a.on(() => {
    stop();
    detach();
    listen();
  });
  peer.incoming("line", "secret-a", 1);
  peer.incoming("line", "secret-a", 2);
  reply(peer)(null, "yes");
  expect(seen).toEqual([1]);
  reply(peer, "exit")(null, true);
  reply(peer, "enter", "secret-a", 1)(null, "yes");
  peer.incoming("line", "secret-a", 3);
  expect(seen).toEqual([1, 3]);
  isolated();
  end();
});

test("A, B, A changes inside emit retire old callbacks before the new join", () => {
  let change: Stop = () => {};
  class Reentrant extends Peer {
    override emit(name: string, ...args: unknown[]) {
      super.emit(name, ...args);
      if (name === "enter" && args[0] === "secret-a" && writes(this).length === 2) change();
      return this;
    }
  }
  const { peer, stop, listen, health, isolated, end } = desk({}, undefined, new Reentrant());
  stop();
  const release = listen();
  change = () => {
    release();
    listen();
  };
  reply(peer, "exit")(null, true);
  expect(writes(peer, "exit")).toHaveLength(2);
  const old = reply(peer, "enter", "secret-a", 1);
  reply(peer, "exit", "secret-a", 1)(null, true);
  old(null, "no");
  expect(health().phase).toBe("joining");
  reply(peer, "enter", "secret-a", 2)(null, "yes");
  expect(health().phase).toBe("active");
  isolated();
  end();
});

test("no leave for an opening released behind an old leave", () => {
  const { peer, stop, listen, isolated, end } = desk();
  stop();
  listen()();
  reply(peer, "exit")(null, true);
  expect(writes(peer, "exit")).toHaveLength(1);
  expect(writes(peer)).toHaveLength(1);
  isolated();
  end();
});

test("the join budget includes a pending leave and its single cleanup retry", () => {
  const { peer, stop, listen, clock, health, isolated, end } = desk();
  stop();
  listen();
  clock.jump(19);
  reply(peer, "exit")(null, true);
  clock.jump(1);
  reply(peer, "exit", "secret-a", 1)(null, true);
  expect(health().joinFailure).toBe("retryable");
  expect(writes(peer)).toHaveLength(1);
  isolated();
  end();
});

test("a listener cannot make a held tail outlive its age while draining", () => {
  const { peer, a, clock, seen, health, isolated, end } = desk({ limits: { ageMs: 5 } });
  a.on(() => clock.jump(5));
  peer.incoming("line", "secret-a", 1);
  peer.incoming("line", "secret-a", 2);
  reply(peer)(null, "yes");
  expect(seen).toEqual([1]);
  expect(health().joinFailure).toBe("retryable");
  isolated();
  end();
});

for (const kind of ["slow join", "slow leave", "throw leave", "async leave", "invalid limits"]) {
  test(`${kind} cannot activate a room or disturb another`, async () => {
    const { clock, peer, stop, listen, health, isolated, end, errors } = desk({
      ...(kind === "invalid limits" ? { limits: { ageMs: 0 } } : {}),
      classifyJoin() {
        if (kind === "slow join") clock.jump(20);
        return "joined";
      },
      acceptLeave() {
        if (kind === "throw leave") throw new Error("private answer");
        if (kind === "async leave") return Promise.reject(new Error("private answer")) as never;
        clock.jump(5);
        return true;
      },
    });
    if (kind !== "invalid limits") reply(peer)(null);
    if (kind.includes("leave")) {
      stop();
      listen();
      reply(peer, "exit")(null, true);
      reply(peer, "exit", "secret-a", 1)(null, true);
      await Promise.resolve();
      expect(writes(peer)).toHaveLength(1);
      if (kind !== "slow leave")
        expect(errors.map((p) => p.code)).toEqual(["listener", "listener"]);
    }
    expect(health().joinFailure).toBe("retryable");
    isolated();
    end();
  });
}

for (const kind of ["throw", "async", "limits", "classifyJoin", "acceptLeave"]) {
  test(`a room setup error reports the cause without sending a join: ${kind}`, async () => {
    const time = setup();
    const peer = new Peer();
    const error = new Error("missing setting");
    const feed = socketIO(
      () => peer,
      { line: keyed(Number) },
      {
        acks: {
          room(route) {
            if (kind === "throw") throw error;
            if (kind === "async") return Promise.resolve(select(route)) as never;
            const room = select(route)!;
            if (kind === "limits") return { ...room, limits: { count: 0 } };
            return { ...room, [kind]: undefined };
          },
        },
      },
    );
    const live = createClient({ feed }, time);
    const a = live.events.feed.line("a");
    a.on(() => {});
    peer.up();
    await Promise.resolve();
    expect(time.errors.map((p) => p.code)).toEqual(["listener"]);
    const cause = time.errors[0]?.cause;
    if (kind === "throw") expect(cause).toBe(error);
    else expect(String(cause)).toContain("acks.room");
    expect(a.status.getSnapshot().joinFailure).toBe("retryable");
    expect(peer.writes).toHaveLength(0);
    live.end();
    expect(time.clock.pending()).toBe(0);
  });
}

for (const traffic of ["messages", "answer"]) {
  test(`joining room ${traffic} renew silence without disabling the timer`, () => {
    const { clock, peer, live, a } = rooms({ silenceMs: 50 });
    for (let i = 1; i <= 2; i++) {
      clock.advance(20);
      if (traffic === "messages") peer.incoming("line", "a", i);
    }
    if (traffic === "answer") reply(peer, "enter", "a")(null, "yes");
    clock.advance(49);
    expect(live.status.feed.getSnapshot().phase).toBe("open");
    expect(a.status.getSnapshot().phase).toBe(traffic === "messages" ? "joining" : "active");
    clock.advance(1);
    expect(live.status.feed.getSnapshot().phase).toBe("waiting");
    live.end();
    expect(clock.pending()).toBe(0);
  });
}

for (const action of ["pause", "end"] as const)
  test(`a denial can ${action} the client from its status listener`, () => {
    const { clock, live, a, stop, peer, peers } = rooms({ keepMs: 5000, stableMs: 10 });
    reply(peer, "enter", "a")(null, "yes");
    peer.down();
    clock.advance(125);
    const next = peers[1]!;
    next.up();
    clock.advance(10);
    stop();
    expect(live.status.feed.getSnapshot().failures).toBe(1);
    let calls = 0;
    // The answer clears the failure count, so this runs before the room is released.
    live.status.feed.subscribe(() => {
      if (!calls++) live[action]();
    });
    expect(() => reply(next, "enter", "a")(null, "no")).not.toThrow();
    expect(calls).toBeGreaterThan(0);
    expect(a.value.getSnapshot()).toBeUndefined();
    live.end();
    expect(clock.pending()).toBe(0);
  });

test("a live heartbeat cannot acknowledge a room or consume its answer", () => {
  const time = setup();
  const peer = new Peer();
  const samples: number[] = [];
  const feed = socketIO(
    () => peer,
    { line: keyed(Number) },
    {
      protocol: {
        read: ([event, key, data]) => ({ event, key: String(key), data }),
        heartbeat: { immediate: true, confirms: true, everyMs: 10, frame: () => ["beat"] },
      },
      acks: {
        room: select,
        heartbeat: { accept: () => true, onRoundTrip: (ms) => samples.push(ms) },
      },
    },
  );
  const live = createClient({ feed }, time);
  const a = live.events.feed.line("secret-a");
  a.on(() => {});
  peer.up();
  const answer = peer.writes.find((frame) => frame[0] === "beat")?.at(-1);
  if (typeof answer !== "function") throw new Error("Missing heartbeat");
  Reflect.apply(answer, undefined, [null]);
  expect(a.status.getSnapshot().phase).toBe("joining");
  reply(peer)(null, "yes");
  expect(a.status.getSnapshot().phase).toBe("active");
  expect(samples).toEqual([0]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a frame that makes the socket ready predates the request, even its last packet", () => {
  const peer = new Peer();
  const time = setup();
  const feed = socketIO(
    () => peer,
    { line: keyed(Number) },
    {
      protocol: {
        waitForReady: true,
        read: ([name, , data]) =>
          name === "start"
            ? [{ type: "ready" }, { event: "line", key: "secret-a", data }]
            : { event: "line", key: "secret-a", data },
      },
      acks: { room: select },
    },
  );
  const live = createClient({ feed }, time);
  const seen: number[] = [];
  live.events.feed.line("secret-a").on((n) => seen.push(n));
  peer.up();
  peer.incoming("early", null, 0);
  peer.incoming("start", null, 1);
  peer.incoming("later", null, 2);
  reply(peer)(null, "yes");
  expect(seen).toEqual([2]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

function rooms(policy: Policy, first = new Peer()) {
  const time = setup();
  const peers: Peer[] = [];
  const feed = socketIO(
    () => {
      const peer = peers.length ? new Peer() : first;
      peers.push(peer);
      return peer;
    },
    { line: keyed(latest(Number)), queue: Number },
    {
      keepMs: 0,
      ...policy,
      protocol: { read: ([event, key, data]) => ({ event, key: String(key), data }) },
      acks: { room: select },
    },
  );
  const live = createClient({ feed }, time);
  const { line, queue } = live.events.feed;
  const a = line("a");
  const stop = a.on(() => {});
  const peer = peers[0]!;
  peer.up();
  return { ...time, live, line, queue, a, stop, peer, peers };
}

for (const when of ["active", "joining"]) {
  test(`keepMs keeps one ${when} room and socket through a remount`, () => {
    const { live, clock, a, stop, peer, peers } = rooms({ keepMs: 5000 });
    const yes = reply(peer, "enter", "a");
    if (when === "active") yes(null, "yes");
    stop();
    if (when === "joining") yes(null, "yes");
    peer.incoming("line", "a", 1);
    clock.advance(4999);
    const off = a.on(() => {});
    expect(peers).toHaveLength(1);
    expect(peer.writes).toHaveLength(1);
    expect(a.status.getSnapshot()).toMatchObject({ phase: "active", freshness: "stale" });
    expect(a.value.getSnapshot()).toBeUndefined();
    peer.incoming("line", "a", 2);
    expect(a.value.getSnapshot()).toBe(2);
    off();
    clock.advance(5000);
    expect(writes(peer, "exit", "a")).toHaveLength(1);
    expect(peer.closes).toBe(1);
    live.end();
    expect(clock.pending()).toBe(0);
  });
}

test("a remount cannot inherit held input or its age from an earlier listener", () => {
  const { live, a, stop, peer, clock } = rooms({ keepMs: 50, limits: { ageMs: 10 } });
  peer.incoming("line", "a", 1);
  stop();
  peer.incoming("line", "a", 2);
  clock.advance(11);
  const seen: number[] = [];
  a.on((n) => seen.push(n));
  peer.incoming("line", "a", 3);
  reply(peer, "enter", "a")(null, "yes");
  expect(seen).toEqual([3]);
  expect(peer.writes).toHaveLength(1);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a listener replaced during a held delivery sees only new input on the kept room", () => {
  const { live, a, stop, peer, clock } = rooms({ keepMs: 50 });
  const seen: number[] = [];
  const off = a.on(() => {
    stop();
    off();
    a.on((n) => seen.push(n));
    peer.incoming("line", "a", 3);
  });
  peer.incoming("line", "a", 1);
  peer.incoming("line", "a", 2);
  reply(peer, "enter", "a")(null, "yes");
  clock.advance(0);
  expect(seen).toEqual([3]);
  expect(peer.writes).toHaveLength(1);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a failed join during keepMs leaves no listener or reservation behind", () => {
  const { live, stop, peer, clock } = rooms({ keepMs: 50, maxKeys: 1 });
  stop();
  reply(peer, "enter", "a")(null, "no");
  expect(live.status.feed.getSnapshot().phase).toBe("idle");
  live.events.feed.line("b").on(() => {});
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a saturated cleanup budget waits for a pending leave without evicting the room", () => {
  const { peer, stop, live, isolated, end } = desk({}, { count: 2 });
  stop();
  const c = live.events.feed.line("c");
  c.on(() => {});
  // The old leave still owns its place, but its answer can free it before this join expires.
  expect(c.status.getSnapshot().phase).toBe("joining");
  expect(writes(peer, "enter", "c")).toHaveLength(0);
  const leave = reply(peer, "exit");
  leave(null, true);
  leave(null, true);
  expect(writes(peer, "enter", "c")).toHaveLength(1);
  reply(peer, "enter", "c")(null, "yes");
  expect(c.status.getSnapshot().phase).toBe("active");
  isolated();
  end();
});

for (const policy of [{ maxKeys: 1 }, { limits: { bytes: 27 } }]) {
  test(`switching at ${JSON.stringify(policy)} spends only the original join window`, () => {
    const { live, line, queue, stop, peer, clock } = rooms({ ...policy, joinTimeoutMs: 20 });
    queue.on(() => {});
    reply(peer, "enter", "a")(null, "yes");
    stop();
    const b = line("b");
    b.on(() => {});
    clock.advance(19);
    expect(b.status.getSnapshot().phase).toBe("joining");
    reply(peer, "exit", "a")(null, true);
    expect(writes(peer, "enter", "b")).toHaveLength(1);
    clock.advance(1);
    reply(peer, "enter", "b")(null, "yes");
    expect(b.status.getSnapshot().joinFailure).toBe("retryable");
    live.end();
    expect(clock.pending()).toBe(0);
  });
}

test("an expired wait cannot join on a late release, even before the timer runs", () => {
  const { live, line, queue, stop, peer, clock } = rooms({ maxKeys: 1, joinTimeoutMs: 20 });
  queue.on(() => {});
  stop();
  const b = line("b");
  b.on(() => {});
  expect(b.status.getSnapshot().phase).toBe("joining");
  clock.jump(20);
  reply(peer, "exit", "a")(null, true);
  clock.advance(60000);
  expect(b.status.getSnapshot().joinFailure).toBe("retryable");
  expect(writes(peer, "enter", "b")).toHaveLength(0);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("leaves answered out of order admit waiting rooms in opening order, skipping stops", () => {
  const { live, line, queue, stop, peer, clock } = rooms({ limits: { count: 2 } });
  queue.on(() => {});
  const other = line("b").on(() => {});
  stop();
  other();
  line("c").on(() => {});
  const cancel = line("d").on(() => {});
  line("e").on(() => {});
  cancel();
  const joins = () => peer.writes.filter(([name]) => name === "enter").map(([, key]) => key);
  expect(joins()).toEqual(["a", "b"]);
  reply(peer, "exit", "b")(null, true);
  expect(joins()).toEqual(["a", "b", "c"]);
  reply(peer, "exit", "a")(null, true);
  expect(joins()).toEqual(["a", "b", "c", "e"]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("an answer inside a queued write also wakes an earlier return to the same key", () => {
  class Immediate extends Peer {
    override emit(name: string, ...args: unknown[]) {
      super.emit(name, ...args);
      if (name === "enter" && args[0] === "c") reply(this, "exit", "a")(null, true);
      return this;
    }
  }
  const { live, line, queue, stop, peer, clock } = rooms({ limits: { count: 2 } }, new Immediate());
  queue.on(() => {});
  const other = line("b").on(() => {});
  stop();
  other();
  line("a").on(() => {});
  line("c").on(() => {});
  line("d").on(() => {});
  reply(peer, "exit", "b")(null, true);
  expect(peer.writes.filter(([name]) => name === "enter").map(([, key]) => key)).toEqual([
    "a",
    "b",
    "c",
    "a",
  ]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a missing leave answer never frees a place or extends the join deadline", () => {
  const { live, line, queue, stop, peer, clock } = rooms({ maxKeys: 1 });
  queue.on(() => {});
  stop();
  const b = line("b");
  b.on(() => {});
  clock.advance(9999);
  expect(b.status.getSnapshot().phase).toBe("joining");
  clock.advance(1);
  expect(b.status.getSnapshot().joinFailure).toBe("retryable");
  reply(peer, "exit", "a")(null, true);
  expect(writes(peer, "enter", "b")).toHaveLength(0);
  live.end();
  expect(clock.pending()).toBe(0);
});

for (const action of ["reconnect", "pause"]) {
  test(`a capacity wait belongs to one socket across ${action}`, () => {
    const { live, line, queue, stop, peer, peers, clock } = rooms({ maxKeys: 1 });
    queue.on(() => {});
    stop();
    const b = line("b");
    b.on(() => {});
    expect(b.status.getSnapshot().phase).toBe("joining");
    const leave = reply(peer, "exit", "a");
    if (action === "pause") {
      live.pause();
      expect(clock.pending()).toBe(0);
      live.resume();
    } else {
      peer.down();
      clock.advance(125);
    }
    const next = peers[1]!;
    next.up();
    leave(null, true);
    expect(writes(peer, "enter", "b")).toHaveLength(0);
    expect(writes(next, "enter", "b")).toHaveLength(1);
    reply(next, "enter", "b")(null, "yes");
    expect(b.status.getSnapshot().phase).toBe("active");
    live.end();
    expect(clock.pending()).toBe(0);
  });
}

test("expiry inside the joining notification never rebuilds a neighbouring channel", () => {
  const { live, clock, isolated, end } = desk();
  const c = live.events.feed.line("c");
  c.status.subscribe(() => {
    if (c.status.getSnapshot().phase === "joining") clock.jump(20);
  });
  c.on(() => {});
  expect(c.status.getSnapshot().joinFailure).toBe("retryable");
  isolated();
  end();
});

test("a selected room cannot spend a legacy join's pending request budget", () => {
  const time = setup();
  const peer = new Peer();
  const feed = socketIO(
    () => peer,
    { line: keyed(Number), queue: Number },
    {
      limits: { count: 1 },
      protocol: {
        waitForReady: true,
        join: () => ["listen"],
        read: ([name]) => (name === "start" ? { type: "ready" } : { event: "queue", data: 8 }),
      },
      acks: { room: select },
    },
  );
  const live = createClient({ feed }, time);
  const seen: number[] = [];
  live.events.feed.line("secret-a").on(() => {});
  live.events.feed.queue.on((n) => seen.push(n));
  peer.up();
  peer.incoming("early");
  peer.incoming("start");
  expect(live.status.feed.getSnapshot().phase).toBe("open");
  expect(seen).toEqual([8]);
  expect(peer.writes.map((frame) => frame[0])).toEqual(["enter", "listen"]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("recording and faults see only data from an accepted opening", () => {
  const peer = new Peer();
  const time = setup();
  const feed = socketIO(
    () => peer,
    { line: keyed(Number), queue: Number },
    {
      protocol: { read: ([event, key, data]) => ({ event, key: String(key), data }) },
      acks: { room: select },
    },
  );
  const tape = record(feed, { redact: ({ event, data }) => ({ event, data }) });
  const wire = faults(tape.source, { seed: 1, drop: 0 });
  const live = createClient({ feed: wire.source }, time);
  live.events.feed.queue.on(() => {});
  const a = live.events.feed.line("secret-a");
  const seen: number[] = [];
  const stop = a.on((n) => seen.push(n));
  peer.up();
  peer.incoming("line", "secret-a", 1);
  reply(peer)(null, "no");
  stop();
  a.on((n) => seen.push(n));
  expect(writes(peer, "exit")).toHaveLength(0);
  peer.incoming("line", "secret-a", 2);
  expect(tape.read().rows).toEqual([]);
  reply(peer, "enter", "secret-a", 1)(null, "yes");
  expect(seen).toEqual([2]);
  expect(tape.read().rows).toEqual([{ event: "line", data: 2, ms: 0 }]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a callback during the write activates only the selected route", () => {
  class Immediate extends Peer {
    override emit(name: string, ...args: unknown[]) {
      super.emit(name, ...args);
      if (name === "enter" && args[0] === "secret-a") {
        this.incoming("line", "secret-a", 1);
        reply(this)(null, "yes");
        this.incoming("line", "secret-a", 2);
      }
      return this;
    }
  }
  const { seen, isolated, end } = desk({}, undefined, new Immediate());
  expect(seen).toEqual([1, 2]);
  isolated();
  end();
});

test("an authoritative denial frees capacity before notifying the room", () => {
  for (const limits of [{ count: 1 }, { bytes: 27 }]) {
    const time = setup();
    const peer = new Peer();
    const feed = socketIO(() => peer, { line: keyed(Number) }, { limits, acks: { room: select } });
    const live = createClient({ feed }, time);
    const a = live.events.feed.line("A"),
      b = live.events.feed.line("B");
    a.status.subscribe(() => {
      if (a.status.getSnapshot().joinFailure === "denied") b.on(() => {});
    });
    a.on(() => {});
    peer.up();
    reply(peer, "enter", "A")(null, "no");
    expect(peer.writes.map((frame) => frame.slice(0, 2))).toEqual([
      ["enter", "A"],
      ["enter", "B"],
    ]);
    reply(peer, "enter", "B")(null, "yes");
    expect(b.status.getSnapshot().phase).toBe("active");
    live.end();
    expect(time.clock.pending()).toBe(0);
  }
});

test("a retired denial cannot clear a pending leave or the replacement's reservation", () => {
  const { stop, listen, peer, health, end } = desk();
  const stale = reply(peer);
  stop();
  const off = listen();
  stale(null, "no");
  expect(writes(peer)).toHaveLength(1);
  reply(peer, "exit")(null, true);
  reply(peer, "enter", "secret-a", 1)(null, "yes");
  expect(health().phase).toBe("active");
  off();
  expect(writes(peer, "exit")).toHaveLength(2);
  end();
});

test("ordinary routes expiring in the joining notification keep ordinary retries", () => {
  const time = setup();
  const peer = new Peer();
  let calls = 0;
  const feed = socketIO(
    () => peer,
    { queue: Number },
    {
      joinTimeoutMs: 10,
      acks: {
        room(route) {
          calls++;
          return select(route);
        },
      },
    },
  );
  const live = createClient({ feed }, time);
  const queue = live.events.feed.queue;
  let first = true;
  queue.status.subscribe(() => {
    if (first && queue.status.getSnapshot().phase === "joining") {
      first = false;
      time.clock.jump(10);
    }
  });
  queue.on(() => {});
  peer.up();
  expect(queue.status.getSnapshot().joinFailure).toBeUndefined();
  expect(calls).toBe(1);
  time.clock.advance(125);
  peer.up();
  expect(queue.status.getSnapshot().phase).toBe("active");
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("checked socket durations fit the host timer before setup", () => {
  const cap = 2147483647;
  let opens = 0;
  const open = () => {
    opens++;
    return new Peer();
  };
  const heartbeat = {
    protocol: {
      read: () => undefined,
      heartbeat: { everyMs: 1, confirms: true, frame: () => ["ping"] as const },
    },
    acks: { heartbeat: { accept: () => true } },
  };
  for (const key of ["joinTimeoutMs", "answerTimeoutMs"]) {
    expect(() =>
      socketIO(open, { line: Number }, { acks: { room: select }, [key]: cap + 1 }),
    ).toThrow(new RegExp(`${key}.*2147483647`));
    expect(() =>
      socketIO(open, { line: Number }, { acks: { room: select }, [key]: cap }),
    ).not.toThrow();
    expect(() => socketIO(open, { line: Number }, { [key]: cap + 1 })).not.toThrow();
  }
  expect(() =>
    socketIO(open, { line: Number }, { ...heartbeat, answerTimeoutMs: cap + 1 }),
  ).toThrow(/answerTimeoutMs.*2147483647/);
  expect(opens).toBe(0);
});

test("a missed leave while the peer is unavailable can still be cleaned up", () => {
  const { peer, stop, listen, health, isolated, end } = desk();
  reply(peer)(null, "yes");
  peer.connected = false;
  stop();
  expect(writes(peer, "exit")).toHaveLength(0);
  peer.connected = true;
  listen();
  expect(writes(peer, "exit")).toHaveLength(1);
  reply(peer, "exit")(null, true);
  reply(peer, "enter", "secret-a", 1)(null, "yes");
  expect(health().phase).toBe("active");
  isolated();
  end();
});

test("a deadline checked from the selector waits for the route decision", () => {
  const time = setup();
  const peer = new Peer();
  let selecting = true;
  const feed = socketIO(
    () => peer,
    { queue: Number, line: keyed(Number) },
    {
      joinTimeoutMs: 10,
      acks: {
        room(route) {
          if (route.key === "slow" && selecting) {
            selecting = false;
            time.clock.jump(10);
            live.resume();
          }
          return select(route);
        },
      },
    },
  );
  const live = createClient({ feed }, time);
  const { line, queue } = live.events.feed;
  queue.on(() => {});
  peer.up();
  line("slow").on(() => {});
  expect(line("slow").status.getSnapshot().joinFailure).toBe("retryable");
  expect(queue.status.getSnapshot()).toMatchObject({ phase: "active", losses: 0 });
  expect(live.status.feed.getSnapshot().phase).toBe("open");
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a small clock rollback cannot overflow a valid callback timer", () => {
  const waits: number[] = [];
  const time = setup();
  class Timed extends Peer {
    override timeout(ms: number) {
      waits.push(ms);
      return this;
    }
  }
  const peer = new Timed();
  const feed = socketIO(
    () => peer,
    { line: keyed(Number) },
    {
      joinTimeoutMs: 2147483647,
      acks: {
        room(route) {
          time.clock.jump(-1);
          return select(route);
        },
      },
    },
  );
  const live = createClient({ feed }, time);
  live.events.feed.line("secret-a").on(() => {});
  peer.up();
  expect(waits).toEqual([2147483647]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});
