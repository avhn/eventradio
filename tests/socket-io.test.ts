import { expect, test } from "bun:test";
import { createClient, latest } from "eventradio";
import { socketIO, type SocketFrame, type SocketIOOptions } from "eventradio/socket-io";
import { checkAdapter } from "eventradio/testing/contract";
import { setup } from "./helper.js";
import { Peer } from "./socket-io-peer.js";

for (const owned of [false, true]) {
  const cases = checkAdapter((_, limits) => {
    let peer = new Peer();
    const peers: Peer[] = [];
    const denied = new Error("No access.");
    const source = socketIO(
      owned
        ? () => {
            peer = new Peer();
            peers.push(peer);
            return peer;
          }
        : peer,
      { sample: Number },
      {
        limits,
        bytes: ([, value]) => (typeof value === "string" ? value.length : 8),
        classify: (reason) => (reason === denied ? "refused" : "retry"),
      },
    );
    let attaches = 0;
    peer.on = new Proxy(peer.on.bind(peer), {
      apply(target, self: Peer, args: Parameters<Peer["on"]>) {
        if (args[0] === "connect") attaches++;
        return Reflect.apply(target, self, args);
      },
    });
    return {
      source,
      open: () => peer.up(),
      send: (n) => peer.incoming("sample", n),
      overflow: () => peer.incoming("sample", "x".repeat(limits.bytes + 1)),
      peer: {
        down: () => peer.down(),
        refuse: () => peer.error(denied),
        capture() {
          const receive = peer.listenersAny()[0]!;
          return () => {
            receive("sample", 0);
          };
        },
        get starts() {
          return owned ? peers.length : attaches;
        },
        get active() {
          return (owned ? peers : [peer]).filter((p) => p.listenersLeft().length).length;
        },
        get closes() {
          return (owned ? peers : [peer]).reduce((n, p) => n + p.closes, 0);
        },
        get credentials() {
          return peers.length;
        },
      },
    };
  });
  for (const item of cases)
    test(`${owned ? "owned" : "borrowed"} Socket.IO: ${item.name}`, item.run);
}

function borrow(peer: Peer | (() => Peer), options: SocketIOOptions = {}) {
  const time = setup();
  const feed = socketIO(peer, { sample: latest(Number) }, options);
  const live = createClient({ feed }, time);
  const { sample } = live.events.feed;
  const seen: number[] = [];
  const listen = () => sample.on((n) => seen.push(n));
  return { ...time, live, sample, seen, listen, status: live.status.feed.getSnapshot };
}

test("a recovered socket flushes before connect, not before the new interval is ready", () => {
  const peer = new Peer();
  peer.up();
  const { live, sample, seen, status, listen, clock, errors } = borrow(peer);
  listen();
  peer.incoming("sample", 1, 2);
  const stale = peer.listenersAny()[0]!;
  peer.down();
  expect(status().phase).toBe("offline");
  expect(clock.pending()).toBe(0);
  peer.connected = peer.recovered = true;
  peer.incoming("sample", 42);
  peer.incoming("sample", 43);
  expect(seen).toEqual([1]);
  expect(sample.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  peer.up();
  stale("sample", 99);
  peer.up();
  peer.incoming("sample", 44);
  expect(seen).toEqual([1, 42, 43, 44]);
  expect(status()).toMatchObject({ phase: "open", ready: 2, failures: 0 });
  expect(peer.listenersAny()).toHaveLength(1);
  live.end();
  expect(peer.listenersLeft()).toEqual([]);
  expect(errors).toEqual([]);
  expect(clock.pending()).toBe(0);
});

test("a join queued behind an early event uses the Socket.IO frame byte estimate", () => {
  const peer = new Peer();
  const { listen, live, clock, errors, seen } = borrow(peer, {
    limits: { bytes: 32 },
    protocol: {
      read: ([event, data]) => ({ event, data }),
      join: () => ["join", "red"],
    },
  });
  listen();
  peer.incoming("sample", "1");
  peer.up();
  expect(seen).toEqual([1]);
  expect(peer.writes).toEqual([["join", "red"]]);
  expect(errors).toEqual([]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("even a buffered ready packet waits for connect", () => {
  const peer = new Peer();
  const { listen, live, status, seen, errors } = borrow(peer, {
    protocol: {
      waitForReady: true,
      read: ([event, data]) => (event === "start" ? { type: "ready" } : { event, data }),
    },
  });
  listen();
  peer.connected = true;
  peer.incoming("sample", 1);
  peer.incoming("start");
  peer.incoming("sample", 2);
  expect(status().ready).toBe(0);
  expect(seen).toEqual([]);
  peer.up();
  expect(seen).toEqual([1, 2]);
  expect(errors).toEqual([]);
  live.end();
});

test("only an inactive owner is asked for help, once until the next connection", () => {
  const peer = new Peer();
  const reasons: unknown[] = [];
  const { live, status, listen, clock } = borrow(peer, {
    needsOwner: (reason) => reasons.push(reason),
  });
  const off = listen();
  peer.error(new Error());
  live.pause();
  live.resume();
  expect(reasons).toEqual(["inactive"]);
  peer.up();
  peer.down();
  peer.error(new Error(), true);
  clock.advance(60000);
  expect(reasons).toHaveLength(1);
  peer.down("io server disconnect");
  peer.error(new Error());
  expect(status().phase).toBe("offline");
  peer.up();
  peer.down("io client disconnect");
  peer.up();
  off();
  clock.advance(100);
  peer.down("io server disconnect");
  listen();
  expect(reasons).toEqual(["inactive", "io server disconnect", "io client disconnect", "inactive"]);
  expect([peer.starts, peer.closes, peer.io.reconnection()]).toEqual([0, 0, true]);
  live.end();
  expect(peer.listenersLeft()).toEqual([]);
});

test("an active failed opening rotates its listener and does not retry the owner's connection", () => {
  const peer = new Peer();
  peer.running = true;
  const { live, status, listen, clock, seen } = borrow(peer);
  listen();
  const first = peer.listenersAny()[0]!;
  peer.error(new Error(), true);
  expect(status().phase).toBe("offline");
  expect(clock.pending()).toBe(0);
  peer.up();
  first("sample", 3);
  peer.incoming("sample", 4);
  expect(seen).toEqual([4]);
  live.end();
});

test("a failed opening cannot hand buffered input to the next connection", () => {
  const peer = new Peer();
  const { live, sample, listen, clock, seen, errors } = borrow(peer);
  listen();
  peer.incoming("sample", 1);
  peer.error(new Error(), true);
  expect(sample.status.getSnapshot()).toMatchObject({ losses: 1, freshness: "stale" });
  expect(errors).toHaveLength(1);
  clock.advance(125);
  peer.up();
  peer.incoming("sample", 2);
  expect(seen).toEqual([2]);
  live.end();
});

for (const bound of ["count", "bytes", "age", "jump"]) {
  test(`the ${bound} bound applies before the borrowed socket connects`, () => {
    const peer = new Peer();
    const { live, listen, status, clock, errors, sample, seen } = borrow(peer, {
      limits: { count: 2, bytes: 8, ageMs: 10 },
      bytes: ([, n]) => Number(n),
    });
    listen();
    peer.incoming("sample", 4);
    peer.incoming("sample", bound === "bytes" ? 5 : 4);
    if (bound === "count") peer.incoming("sample", 1);
    if (bound === "age") clock.advance(10);
    if (bound === "jump") clock.jump(10);
    peer.up();
    expect(seen).toEqual([]);
    expect(errors.map((p) => p.code)).toEqual(["overflow"]);
    expect(status().phase).toBe("waiting");
    expect(sample.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
    clock.advance(125);
    peer.incoming("sample", 1);
    expect(seen).toEqual([1]);
    expect([peer.starts, peer.closes]).toEqual([0, 0]);
    live.end();
    expect(clock.pending()).toBe(0);
  });
}

test("reserved names and acknowledgement callbacks never become application data", () => {
  const peer = new Peer();
  peer.up();
  const frames: SocketFrame[] = [];
  const { live, listen, seen, errors } = borrow(peer, {
    protocol: {
      read(frame) {
        frames.push(frame);
        return { event: "sample", data: frame[1] };
      },
    },
  });
  listen();
  peer.incoming("disconnect", 1);
  peer.incoming("newListener", 2);
  peer.incoming("sample", 3, () => {});
  expect(frames).toEqual([["sample", 3]]);
  expect(seen).toEqual([3]);
  expect(errors).toEqual([]);
  live.end();
});

for (const owned of [false, true]) {
  test(`${owned ? "an owned" : "a borrowed"} socket leaves incoming acknowledgements to the app`, () => {
    const peer = new Peer();
    const { live, sample, listen, seen, errors } = borrow(owned ? () => peer : peer);
    let answers = 0;
    const answer = () => answers++;
    listen();
    peer.up();
    peer.incoming("sample", 3, answer);
    peer.incoming("chat", "hello", answer);
    peer.incoming("ping me", answer);
    peer.incoming("sample", 4);
    expect(seen).toEqual([3, 4]);
    expect(sample.status.getSnapshot()).toMatchObject({ freshness: "current", losses: 0 });
    expect([answers, peer.writes, errors]).toEqual([0, [], []]);
    live.end();
  });
}

test("late factories dispose of their own socket without opening it", async () => {
  const time = setup();
  const late = Promise.withResolvers<Peer>();
  const peer = new Peer();
  const feed = socketIO(() => late.promise, { sample: Number });
  const live = createClient({ feed }, time);
  live.events.feed.sample.on(() => {});
  live.end();
  late.resolve(peer);
  await late.promise;
  expect([peer.starts, peer.closes]).toEqual([0, 1]);
  expect(peer.listenersLeft()).toEqual([]);
  expect(time.errors).toEqual([]);
  expect(time.clock.pending()).toBe(0);
});

test("owned manager pings keep a quiet link alive until silence expires", () => {
  const time = setup();
  const peer = new Peer();
  const feed = socketIO(() => peer, { sample: Number }, { silenceMs: 30000 });
  const live = createClient({ feed }, time);
  live.events.feed.sample.on(() => {});
  expect(peer.io.reconnection()).toBe(false);
  expect(peer.starts).toBe(1);
  peer.up();
  for (let n = 0; n < 4; n++) {
    time.clock.advance(25000);
    for (const ping of peer.io.listeners("ping")) ping();
  }
  expect(live.status.feed.getSnapshot().phase).toBe("open");
  time.clock.advance(30000);
  expect(time.errors.map((p) => p.code)).toEqual(["timeout"]);
  expect(peer.listenersLeft()).toEqual([]);
  expect(peer.closes).toBe(1);
  live.end();
});

test("ignored input before a failed connection does not count as a dropped event", () => {
  const peer = new Peer();
  const { live, listen, status, errors, clock } = borrow(peer, {
    protocol: { read: () => undefined },
  });
  listen();
  peer.incoming("ignored", 1);
  peer.error(new Error(), true);
  expect(status().phase).toBe("offline");
  expect(errors).toEqual([]);
  expect(clock.pending()).toBe(0);
  live.end();
});

test("a failed attachment removes exact listeners and leaves the borrowed manager unchanged", () => {
  const peer = new Peer();
  const other = () => {};
  peer.onAny(other).on("connect", other);
  const add = peer.onAny.bind(peer);
  peer.onAny = (receive) => {
    add(receive);
    throw new Error("The owner could not install another listener.");
  };
  const { live, listen, status, errors, clock } = borrow(peer);
  listen();
  expect(peer.listenersLeft()).toEqual([other, other]);
  expect(status().phase).toBe("waiting");
  expect(errors).toHaveLength(1);
  expect(peer.io.reconnection()).toBe(true);
  expect(peer.closes).toBe(0);
  live.end();
  expect(clock.pending()).toBe(0);
});

for (const owned of [false, true]) {
  test(`ending during ${owned ? "owned" : "borrowed"} registration leaves no listeners or new connection`, () => {
    const peer = new Peer();
    const { live, listen, clock } = borrow(owned ? () => peer : peer);
    const add = peer.onAny.bind(peer);
    peer.onAny = (receive) => {
      live.end();
      return add(receive);
    };
    listen();
    expect(peer.listenersLeft()).toEqual([]);
    expect([peer.starts, peer.closes]).toEqual([0, owned ? 1 : 0]);
    expect(clock.pending()).toBe(0);
  });
}

test("one throwing removal cannot strand the other Socket.IO listeners", () => {
  const peer = new Peer();
  const { live, listen, clock } = borrow(() => peer);
  const remove = peer.offAny.bind(peer);
  peer.offAny = (receive) => {
    remove(receive);
    throw new Error("Failed to remove the listener.");
  };
  listen();
  peer.up();
  live.end();
  expect(peer.listenersLeft()).toEqual([]);
  expect(peer.closes).toBe(1);
  expect(clock.pending()).toBe(0);
});

test("measuring a Socket.IO frame counts toward its age limit", () => {
  const peer = new Peer();
  const { live, listen, clock, seen, errors } = borrow(peer, {
    limits: { ageMs: 10 },
    bytes() {
      clock.jump(10);
      return 1;
    },
  });
  listen();
  peer.up();
  peer.incoming("sample", 1);
  expect(seen).toEqual([]);
  expect(errors.map((e) => e.code)).toEqual(["overflow"]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a callback that runs before a Socket.IO frame is read counts toward its age", () => {
  const peer = new Peer();
  const time = setup();
  const feed = socketIO(
    peer,
    { old: String, sample: Number },
    { keepMs: 10, limits: { ageMs: 5 } },
  );
  const live = createClient({ feed }, time);
  const { old, sample } = live.events.feed;
  const seen: number[] = [];
  sample.on((n) => seen.push(n));
  const stop = old.on(() => {});
  peer.up();
  old.status.subscribe(() => {
    if (old.status.getSnapshot().phase === "idle") time.clock.jump(6);
  });
  stop();
  time.clock.jump(10);
  peer.incoming("sample", 12);
  expect(seen).toEqual([]);
  expect(time.errors.map((e) => e.code)).toEqual(["overflow"]);
  live.end();
});

test("a borrowed socket reattaches after a missing heartbeat without taking over retries", () => {
  const peer = new Peer();
  peer.up();
  const { live, listen, status, clock } = borrow(peer, {
    answerTimeoutMs: 100,
    protocol: {
      read: ([event, data]) => ({ event, data }),
      heartbeat: { everyMs: 500, confirms: true, frame: () => ["pulse"] },
    },
  });
  listen();
  clock.advance(500);
  const ack = peer.writes[0]?.[1];
  if (typeof ack !== "function") throw new Error("feed.pulse: Request an acknowledgement.");
  Reflect.apply(ack, undefined, [new Error("The acknowledgement timed out.")]);
  peer.incoming("sample", 1);
  clock.advance(100);
  expect(status().phase).toBe("waiting");
  expect(peer.listenersLeft()).toEqual([]);
  clock.advance(125);
  expect(status()).toMatchObject({ phase: "open", ready: 2 });
  expect([peer.starts, peer.closes]).toEqual([0, 0]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a protocol that disconnects while reading cannot fail the next borrowed interval", () => {
  const peer = new Peer();
  peer.up();
  const { live, listen, seen, errors, status } = borrow(peer, {
    protocol: {
      read([event, data]) {
        if (event === "old") {
          peer.down();
          peer.up();
          throw new Error("The old connection has gone away.");
        }
        return { event, data };
      },
    },
  });
  listen();
  peer.incoming("old");
  peer.incoming("sample", 2);
  expect(seen).toEqual([2]);
  expect(errors).toEqual([]);
  expect(status()).toMatchObject({ phase: "open", ready: 2 });
  live.end();
});

test("the byte estimate counts the name, text, binary and other arguments without stringifying them", () => {
  const peer = new Peer();
  peer.up();
  const { live, listen, seen, errors } = borrow(peer, {
    limits: { count: 8, bytes: 18 + 3 + 4 + 1024, ageMs: 100 },
  });
  const other = {
    toJSON() {
      throw new Error("Do not serialize arguments.");
    },
  };
  listen();
  peer.incoming("sample", "1", new Uint8Array(4), other);
  peer.incoming("sample", "2", new Uint8Array(5), other);
  expect(seen).toEqual([1]);
  expect(errors.map((p) => p.code)).toEqual(["overflow"]);
  live.end();
});

for (const decision of ["retry", "refresh", "now"] as const) {
  test(`a borrowed ${decision} drops early data without missing an immediate owner reconnect`, () => {
    const peer = new Peer();
    peer.up();
    const reasons: unknown[] = [];
    const { live, listen, seen, sample, status } = borrow(peer, {
      classify: () => decision,
      needsOwner: (reason) => reasons.push(reason),
      protocol: {
        waitForReady: true,
        read: ([event, data]) => (event === "start" ? { type: "ready" } : { event, data }),
      },
    });
    listen();
    const old = peer.listenersAny()[0]!;
    peer.incoming("sample", 1);
    peer.down("io server disconnect");
    expect(reasons).toEqual(["io server disconnect"]);
    expect(sample.status.getSnapshot()).toMatchObject({ losses: 1, freshness: "stale" });
    expect(status()).toMatchObject({ phase: "offline", failures: 0 });
    peer.up();
    old("sample", 2);
    peer.incoming("start");
    peer.incoming("sample", 3);
    expect(seen).toEqual([3]);
    live.end();
  });
}

test("discarding an opening records loss without delaying the requested credential refresh", () => {
  const time = setup();
  const peer = new Peer();
  const refreshes: boolean[] = [];
  const feed = socketIO(
    ({ refresh }) => {
      refreshes.push(refresh);
      return peer;
    },
    { sample: Number },
    {
      protocol: {
        waitForReady: true,
        read: ([event, data]) =>
          event === "expired" ? { type: "fail", how: "refresh" } : { event, data },
      },
    },
  );
  const live = createClient({ feed }, time);
  const { sample } = live.events.feed;
  sample.on(() => {});
  peer.up();
  peer.incoming("sample", 1);
  peer.incoming("expired");
  time.clock.advance(0);
  expect(refreshes).toEqual([false, true]);
  expect(sample.status.getSnapshot()).toMatchObject({ losses: 1, freshness: "stale" });
  live.end();
});

test("a borrowed handshake starts its own deadline on connect and clears it on down and ready", () => {
  const peer = new Peer();
  const { live, clock, errors, listen, status } = borrow(peer, {
    connectTimeoutMs: 50,
    protocol: { hello: () => [["prepare"]], waitForReady: true, read: () => ({ type: "ready" }) },
  });
  listen();
  clock.advance(1000);
  peer.up();
  clock.advance(49);
  peer.down();
  clock.advance(1000);
  expect(errors).toEqual([]);
  peer.up();
  clock.advance(50);
  expect(errors.map((e) => e.code)).toEqual(["timeout"]);
  expect(status().phase).toBe("waiting");
  clock.advance(125);
  peer.incoming("start");
  clock.advance(1000);
  expect(status().phase).toBe("open");
  expect([peer.starts, peer.closes]).toEqual([0, 0]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a borrowed room leaves on pause and end, but not across a disconnect", () => {
  const peer = new Peer();
  peer.up();
  const { live, listen } = borrow(peer, {
    protocol: {
      join: ({ id }) => ["join", id],
      leave: ({ id }) => ["leave", id],
      read: () => undefined,
    },
  });
  listen();
  peer.down();
  peer.up();
  live.pause();
  live.resume();
  live.end();
  expect(peer.writes).toEqual([
    ["join", 1],
    ["join", 2],
    ["leave", 2],
    ["join", 3],
    ["leave", 3],
  ]);
  expect(peer.closes).toBe(0);
});

test("a missed borrowed heartbeat withdraws proof on resume before delayed tasks run", () => {
  const peer = new Peer();
  peer.up();
  const { live, listen, clock, status, sample } = borrow(peer, {
    answerTimeoutMs: 20,
    protocol: {
      heartbeat: { everyMs: 10, confirms: true, frame: () => ["beat"] },
      read: ([event, data]) => ({ event, data }),
    },
  });
  listen();
  peer.incoming("sample", 1);
  clock.advance(10);
  clock.jump(3600000);
  live.resume();
  expect(status().phase).toBe("waiting");
  expect(sample.status.getSnapshot().freshness).toBe("stale");
  live.end();
});

test("a heartbeat answered by ordinary input needs no transport callback", () => {
  const peer = new Peer();
  peer.up();
  const { live, listen, clock } = borrow(peer, {
    protocol: {
      heartbeat: { everyMs: 10, frame: () => ["beat"] },
      read: ([event, data]) => ({ event, data }),
    },
  });
  listen();
  clock.advance(10);
  peer.incoming("sample", 2);
  clock.advance(10);
  expect(peer.writes).toEqual([["beat"], ["beat"]]);
  live.end();
});

test("a leave cannot follow a reconnect inside borrowed teardown", () => {
  const peer = new Peer();
  peer.up();
  const { live, listen } = borrow(peer, {
    protocol: {
      read: () => undefined,
      join: () => ["join"],
      leave() {
        peer.down();
        peer.up();
        return ["leave"];
      },
    },
  });
  listen();
  live.end();
  expect(peer.writes).toEqual([["join"]]);
});

test("explicit pongs do not accumulate outstanding transport acknowledgements", () => {
  const peer = new Peer();
  peer.up();
  const { live, listen, clock } = borrow(peer, {
    protocol: {
      heartbeat: { everyMs: 10, confirms: true, frame: () => ["beat"] },
      read: () => ({ type: "pong" }),
    },
  });
  listen();
  for (let i = 0; i < 5; i++) {
    clock.advance(10);
    peer.incoming("pong");
  }
  expect(peer.writes.filter((frame) => typeof frame[1] === "function")).toHaveLength(1);
  live.end();
});

test("network returns leave borrowed reconnection to the owner", () => {
  const peer = new Peer();
  const feed = socketIO(peer, { count: Number }, { retryOnReturn: true });
  let wake: () => void = () => {};
  const time = setup();
  const live = createClient(
    { feed },
    {
      ...time,
      lifecycle(controls) {
        wake = controls.wake;
        return () => {};
      },
    },
  );
  live.events.feed.count.on(() => {});
  peer.up();
  peer.down();
  wake();
  time.clock.advance(30000);
  expect(live.status.feed.getSnapshot().phase).toBe("offline");
  live.end();
  expect([peer.starts, peer.closes]).toEqual([0, 0]);
});
