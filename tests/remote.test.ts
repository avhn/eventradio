import { expect, test } from "bun:test";
import {
  createClient,
  keyed,
  latest,
  source,
  type Attempt,
  type Events,
  type Sink,
  type Source,
} from "eventradio";
import { socketIO } from "eventradio/socket-io";
import { testSource } from "eventradio/testing";
import { webSocket } from "eventradio/websocket";
import { network } from "./wire.js";
import { host, remote, type Port } from "../src/remote.js";
import { setup } from "./helper.js";
import { Peer } from "./socket-io-peer.js";

function ports() {
  const { port1, port2 } = new MessageChannel();
  function side(port: MessagePort): Port {
    return {
      send: (message) => port.postMessage(message),
      listen(handle) {
        port.onmessage = (event) => handle(event.data);
        return () => {
          port.onmessage = null;
        };
      },
      close: () => port.close(),
    };
  }
  return [side(port1), side(port2)] as const;
}

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
async function until(check: () => boolean) {
  for (let i = 0; i < 100 && !check(); i++) await turn();
  expect(check()).toBe(true);
}

test("listeners share a remote join and the page owns freshness", async () => {
  const options = setup();
  const wire = testSource({ price: keyed(latest(Number)) });
  const [page, server] = ports();
  const stop = host(wire.source, server, {
    clock: options.clock,
    signal: new AbortController().signal,
  });
  const live = createClient({ market: remote(wire.source, () => page) }, options);
  try {
    const price = live.events.market.price("");
    const seen: number[] = [];
    price.on((value) => seen.push(value));
    live.events.market.price("").on((value) => seen.push(value));
    await until(() => wire.starts === 1);
    const peer = wire.at(0);
    peer.open();
    await until(() => peer.joins.length === 1);
    wire.raw("price", [""], "42");
    await until(() => seen.length === 2);
    expect(seen).toEqual([42, 42]);
    expect(price.status.getSnapshot().freshness).toBe("current");
    peer.down();
    await until(() => price.status.getSnapshot().freshness === "stale");
    expect(options.errors.map((e) => e.code)).toEqual(["transport"]);
  } finally {
    live.end();
    stop();
  }
  expect(options.clock.pending()).toBe(0);
});

test("the first snapshot arriving with ready covers the channels wanted during login", async () => {
  const options = setup();
  const { sockets, make } = network();
  const feed = webSocket(
    "wss://example.org",
    { count: Number, name: String },
    {
      make,
      protocol: {
        waitForReady: true,
        read: () => [
          { event: "count", data: 2 },
          { type: "ready" },
          { event: "name", data: "Desk" },
        ],
      },
    },
  );
  const [page, server] = ports();
  const stop = host(feed, server, { clock: options.clock, signal: new AbortController().signal });
  const live = createClient({ feed: remote(feed, () => page) }, options);
  try {
    const { count, name } = live.events.feed;
    count.on(() => {});
    await until(() => sockets.length === 1);
    name.on(() => {});
    await turn();
    sockets[0]!.open();
    sockets[0]!.message("snapshot");
    await until(() => name.value.getSnapshot() === "Desk");
    expect(count.value.getSnapshot()).toBe(2);
  } finally {
    live.end();
    stop();
  }
});

function relay<E extends Events>(feed: Source<E>) {
  const options = setup();
  const controller = new AbortController();
  const batches: number[] = [];
  let paused = false,
    ack = true;
  const waiting: (() => void)[] = [];
  const market = remote(feed, () => {
    const [page, server] = ports();
    host(
      feed,
      {
        ...server,
        send(message) {
          if (Array.isArray(message) && message[0] === "batch") {
            batches.push((message[1] as unknown[]).length);
            if (paused) {
              waiting.push(() => server.send(message));
              return;
            }
          }
          server.send(message);
        },
      },
      { signal: controller.signal, clock: options.clock },
    );
    return {
      ...page,
      send(message) {
        if (!ack && Array.isArray(message) && message[0] === "ack") return;
        page.send(message);
      },
    };
  });
  const live = createClient({ market }, options);
  return {
    ...options,
    live,
    batches,
    status: live.status.market.getSnapshot,
    pause() {
      paused = true;
    },
    resume() {
      for (const run of waiting) run();
    },
    dropAck() {
      ack = false;
    },
    stop() {
      live.end();
      controller.abort();
    },
  };
}

test("an immediate first snapshot covers every subscription made in the opening task", async () => {
  const feed = source(
    {
      owner: "owned",
      create: () => (attempt) => ({
        start() {
          const sinks = new Set<Sink>();
          attempt.ready((sink) => {
            sinks.add(sink);
            sink.joined();
            return () => sinks.delete(sink);
          });
          for (const sink of sinks) sink.receive(sink.key);
        },
        stop() {},
      }),
    },
    { name: keyed(String) },
  );
  const r = relay(feed);
  try {
    const { name } = r.live.events.market;
    name("A").on(() => {});
    name("B").on(() => {});
    await until(() => name("B").status.getSnapshot().phase === "active");
    await turn();
    expect(name("A").value.getSnapshot()).toBe("A");
    expect(name("B").value.getSnapshot()).toBe("B");
  } finally {
    r.stop();
  }
});

test("a borrowed connection can reopen with an immediate snapshot without waiting for a round trip", async () => {
  const wire = testSource({ count: latest(Number) }, { owner: "borrowed" });
  const r = relay(wire.source);
  try {
    const count = r.live.events.market.count;
    const seen: number[] = [];
    count.on((value) => seen.push(value));
    await until(() => wire.starts === 1);
    const peer = wire.at(0);
    peer.open();
    wire.raw("count", "4");
    await until(() => count.value.getSnapshot() === 4);
    peer.down();
    peer.open();
    peer.joins[0]!.receive("old");
    wire.raw("count", "7");
    await until(() => count.status.getSnapshot().ready === 2);
    await turn();
    expect(seen).toEqual([4, 7]);
    expect(count.status.getSnapshot()).toMatchObject({ losses: 1, freshness: "current" });
    expect(peer.joins).toHaveLength(2);
    expect(peer.joins[0]!.id).not.toBe(peer.joins[1]!.id);
    expect(peer.leaves).toBe(1);
    expect(wire.starts).toBe(1);
  } finally {
    r.stop();
  }
});

test("one task sends one batch, and ending inside it cuts off all remaining work", async () => {
  const wire = testSource({ count: Number });
  const r = relay(wire.source);
  try {
    const seen: number[] = [];
    r.live.events.market.count.on((n) => {
      seen.push(n);
      if (n === 2) r.live.end();
    });
    await until(() => wire.starts === 1);
    const peer = wire.at(0);
    peer.open();
    await until(() => peer.joins.length === 1);
    for (let i = 1; i <= 3; i++) peer.joins[0]!.receive(i);
    await until(() => peer.stops === 1);
    expect(seen).toEqual([1, 2]);
    expect(r.batches).toEqual([3]);
    expect(peer.leaves).toBe(1);
    expect(r.clock.pending()).toBe(0);
  } finally {
    r.stop();
  }
});

test("one refusal retires only that channel, a login refusal erases the rest without retry", async () => {
  const wire = testSource({ count: latest(Number), note: String });
  const r = relay(wire.source);
  try {
    const { count, note } = r.live.events.market;
    count.on(() => {});
    note.on(() => {});
    await until(() => wire.starts === 1);
    const peer = wire.at(0);
    peer.open();
    await until(() => peer.joins.length === 2);
    peer.joins.find((s) => s.event === "note")!.refuse();
    wire.raw("count", "3");
    await until(() => count.value.getSnapshot() === 3);
    expect(note.status.getSnapshot().phase).toBe("refused");
    expect(r.status().phase).toBe("open");
    peer.fail("refused");
    await until(() => r.status().phase === "refused");
    expect(count.value.getSnapshot()).toBeUndefined();
    r.clock.advance(60000);
    expect(wire.starts).toBe(1);
    expect(r.errors.map((e) => [e.code, e.event])).toEqual([
      ["refused", "note"],
      ["refused", undefined],
    ]);
  } finally {
    r.stop();
  }
});

test("leaving a room with no leave frame plans one reconnect and waits for new evidence", async () => {
  const { make, sockets } = network();
  const r = relay(
    webSocket(
      "wss://example.org",
      { quote: keyed(latest(Number)) },
      {
        make,
        keepMs: 10,
        protocol: {
          join: ({ key }) => key,
          read: () => ({ event: "quote", key: "A", data: 4 }),
        },
      },
    ),
  );
  try {
    const quote = r.live.events.market.quote;
    quote("A").on(() => {});
    const stop = quote("B").on(() => {});
    await until(() => sockets.length === 1);
    sockets[0]!.open();
    await until(() => sockets[0]!.sent.length === 2);
    sockets[0]!.message("update");
    await until(() => quote("A").value.getSnapshot() === 4);
    stop();
    r.clock.advance(10);
    await until(() => r.status().phase === "rebuilding");
    r.clock.advance(10);
    await until(() => sockets.length === 2);
    sockets[1]!.open();
    await until(() => quote("A").status.getSnapshot().ready === 2);
    expect(quote("A").status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
    expect(sockets[1]!.sent).toEqual(["A"]);
    expect(r.status().failures).toBe(0);
    expect(r.errors).toEqual([]);
  } finally {
    r.stop();
  }
});

test("a refresh respects a server floor and a probe requires a real server answer", async () => {
  const attempts: Attempt[] = [];
  let probes = 0;
  const feed = source(
    {
      owner: "owned",
      create: () => (attempt) => ({
        start() {
          attempts.push(attempt);
          if (attempts.length === 1) {
            attempt.retryAfter(1500, "now");
            attempt.fail("refresh");
          } else
            attempt.ready((sink) => {
              sink.joined();
              return () => {};
            });
        },
        stop() {},
        probe() {
          probes++;
        },
      }),
    },
    { count: Number },
    { silenceMs: 40, answerTimeoutMs: 10 },
  );
  const r = relay(feed);
  try {
    r.live.events.market.count.on(() => {});
    await until(() => r.status().phase === "waiting");
    expect(r.status().retryAt).toBe(1500);
    r.clock.advance(1500);
    await until(() => r.live.events.market.count.status.getSnapshot().phase === "active");
    expect(attempts.map((a) => a.refresh)).toEqual([false, true]);
    r.clock.advance(40);
    await until(() => probes === 1);
    r.clock.advance(10);
    expect(r.errors.map((e) => e.code)).toEqual(["transport", "timeout"]);
    expect(r.status().phase).toBe("waiting");
  } finally {
    r.stop();
  }
});

for (const breach of ["oversized input", "slow decoder", "oversized result"] as const) {
  test(`the port budget covers the worker decoder: ${breach}`, async () => {
    const options = setup();
    const wire = testSource(
      { sample: (value: unknown) => value },
      { policy: { limits: { count: 2, bytes: 8, ageMs: 50 } } },
    );
    const [page, server] = ports();
    let decoded = 0;
    const stop = host(
      wire.source,
      server,
      { clock: options.clock, signal: new AbortController().signal },
      () => {
        decoded++;
        if (breach === "slow decoder") options.clock.jump(50);
        return new Uint8Array(breach === "oversized result" ? 9 : 1);
      },
    );
    const live = createClient({ feed: remote(wire.source, () => page) }, options);
    try {
      const sample = live.events.feed.sample;
      sample.on(() => {});
      await until(() => wire.starts === 1);
      const peer = wire.at(0);
      peer.open();
      peer.joins[0]!.receive(0, breach === "oversized input" ? 9 : 1);
      await until(() => options.errors.length > 0 || sample.value.getSnapshot() !== undefined);
      expect(decoded).toBe(breach === "oversized input" ? 0 : 1);
      expect(sample.value.getSnapshot()).toBeUndefined();
      expect(options.errors.map((e) => e.code)).toEqual(["overflow"]);
    } finally {
      live.end();
      stop();
    }
    expect(options.clock.pending()).toBe(0);
  });
}

for (const breach of ["bytes", "count", "late delivery", "missing acknowledgement"] as const) {
  test(`a port overflow breaks coverage and discards the backlog: ${breach}`, async () => {
    const wire = testSource(
      { count: latest(Number) },
      { policy: { limits: { count: 2, bytes: 8, ageMs: 50 } } },
    );
    const r = relay(wire.source);
    try {
      const count = r.live.events.market.count;
      count.on(() => {});
      await until(() => wire.starts === 1);
      const peer = wire.at(0);
      peer.open();
      await until(() => count.status.getSnapshot().phase === "active");
      const sink = peer.joins[0]!;
      if (breach === "late delivery") r.pause();
      if (breach === "missing acknowledgement") r.dropAck();
      sink.receive(1, breach === "bytes" ? 9 : 1);
      if (breach === "count") {
        sink.receive(2, 1);
        sink.receive(3, 1);
      }
      if (breach === "late delivery") {
        await until(() => r.batches.length === 1);
        r.clock.jump(50);
        r.resume();
      }
      if (breach === "missing acknowledgement") {
        await until(() => count.value.getSnapshot() === 1);
        r.clock.advance(50);
      }
      await until(() => r.status().phase === "waiting");
      expect(count.value.getSnapshot()).toBe(breach === "missing acknowledgement" ? 1 : undefined);
      expect(count.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
      expect(r.errors.map((e) => e.code)).toEqual(["overflow"]);
    } finally {
      r.stop();
    }
    expect(r.clock.pending()).toBe(0);
  });
}

test("a key dropped during login is not acquired when a different key keeps the attempt alive", async () => {
  const wire = testSource({ price: keyed(Number) }, { policy: { keepMs: 0 } });
  const r = relay(wire.source);
  try {
    const { price } = r.live.events.market;
    const stop = price("old").on(() => {});
    price("new").on(() => {});
    stop();
    await until(() => wire.starts === 1);
    await turn();
    const peer = wire.at(0);
    peer.open();
    await until(() => price("new").status.getSnapshot().phase === "active");
    expect(peer.joins.map((s) => s.key)).toEqual(["new"]);
  } finally {
    r.stop();
  }
});

test("late replies and data from an old join cannot reach a replacement on the same port", async () => {
  const wire = testSource({ price: keyed(Number) }, { policy: { keepMs: 0 }, holdAck: true });
  const r = relay(wire.source);
  try {
    const { price } = r.live.events.market;
    const old = price("A").on(() => {});
    price("B").on(() => {});
    await until(() => wire.starts === 1);
    const peer = wire.at(0);
    peer.open();
    await until(() => peer.joins.length === 2);
    await until(() => price("A").status.getSnapshot().phase === "joining");
    const stale = peer.joins[0]!;
    old();
    const seen: number[] = [];
    price("A").on((value) => seen.push(value));
    stale.joined();
    stale.receive(1);
    stale.refuse();
    await until(() => peer.joins.length === 3);
    const current = peer.joins[2]!;
    expect(stale.signal.aborted).toBe(true);
    expect(current.id).not.toBe(stale.id);
    current.joined();
    current.receive(2);
    await until(() => seen.includes(2));
    expect(seen).toEqual([2]);
    expect(r.errors).toEqual([]);
  } finally {
    r.stop();
  }
});

test("a heartbeat behind the relay times out in the page and answers renew it", async () => {
  const net = network();
  const feed = webSocket(
    "wss://desk.example/count",
    { count: Number },
    {
      make: net.make,
      answerTimeoutMs: 50,
      protocol: {
        heartbeat: { everyMs: 100, frame: () => "ping" },
        read: (frame) => (frame === "pong" ? { type: "pong" } : { event: "count", data: frame }),
      },
    },
  );
  const r = relay(feed);
  try {
    r.live.events.market.count.on(() => {});
    await until(() => net.sockets.length === 1);
    const socket = net.sockets[0]!;
    socket.open();
    await until(() => r.live.status.market.getSnapshot().phase === "open");
    await turn();
    r.clock.advance(100);
    expect(socket.sent).toEqual(["ping"]);
    socket.message("pong");
    await turn();
    r.clock.advance(100);
    expect(socket.sent).toEqual(["ping", "ping"]);
    await turn();
    r.clock.advance(49);
    expect(r.live.status.market.getSnapshot().phase).toBe("open");
    r.clock.advance(1);
    expect(r.live.status.market.getSnapshot().phase).toBe("waiting");
    expect(r.errors.map((e) => e.code)).toEqual(["timeout"]);
  } finally {
    r.stop();
  }
});

test("a borrowed socket behind the relay keeps its handshake deadline and counts early input it lost", async () => {
  const peer = new Peer();
  const feed = socketIO(
    peer,
    { count: Number },
    {
      connectTimeoutMs: 50,
      protocol: {
        waitForReady: true,
        read: ([name, data]) => (name === "ready" ? { type: "ready" } : { event: "count", data }),
      },
    },
  );
  const r = relay(feed);
  try {
    const { count } = r.live.events.market;
    count.on(() => {});
    await until(() => peer.listenersAny().length === 1);
    peer.up();
    peer.incoming("count", 1);
    peer.down();
    await until(() => r.errors.length === 1);
    expect(r.errors.map((e) => e.code)).toEqual(["loss"]);
    expect(count.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
    peer.up();
    await turn();
    r.clock.advance(50);
    expect(r.errors.map((e) => e.code)).toEqual(["loss", "timeout"]);
    expect(peer.closes).toBe(0);
  } finally {
    r.stop();
  }
});

test("worker heartbeat checks and samples stay at the host, even across sleep", async () => {
  const options = setup();
  const peer = new Peer();
  const samples: number[] = [];
  const feed = socketIO(
    () => peer,
    { count: Number },
    {
      protocol: {
        read: () => undefined,
        heartbeat: { everyMs: 10, immediate: true, confirms: true, frame: () => ["beat"] },
      },
      answerTimeoutMs: 20,
      acks: {
        heartbeat: {
          accept: () => true,
          onRoundTrip(ms) {
            samples.push(ms);
            throw new Error("observer");
          },
        },
      },
    },
  );
  const [page, server] = ports();
  const stop = host(feed, server, { clock: options.clock, signal: new AbortController().signal });
  const live = createClient({ feed: remote(feed, () => page) }, options);
  try {
    live.events.feed.count.on(() => {});
    await until(() => peer.starts === 1);
    peer.up();
    await until(() => live.status.feed.getSnapshot().phase === "open");
    const answer = (index: number) => {
      const ack = peer.writes[index]?.at(-1);
      if (typeof ack !== "function") throw new Error("Missing callback");
      Reflect.apply(ack, undefined, [null]);
    };
    options.clock.advance(3);
    answer(0);
    await until(() => options.errors.length === 1);
    expect(options.errors[0]?.code).toBe("listener");
    options.clock.advance(7);
    options.clock.jump(20);
    answer(1);
    expect(samples).toEqual([3]);
    live.resume();
    expect(live.status.feed.getSnapshot().phase).toBe("waiting");
  } finally {
    live.end();
    stop();
  }
  expect(options.clock.pending()).toBe(0);
});
