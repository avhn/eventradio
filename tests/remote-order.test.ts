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
import { testSource } from "eventradio/testing";
import { webSocket } from "eventradio/websocket";
import type { Delivery } from "../src/channel.js";
import { host, remote } from "../src/remote.js";
import { setup } from "./helper.js";
import { network } from "./wire.js";

const limits = { count: 2, bytes: 1024, ageMs: 50 };

// Suspend either direction independently without changing the order of messages.
function inbox() {
  const messages: unknown[] = [];
  let read: ((message: unknown) => void) | undefined;
  return {
    messages,
    push: (message: unknown) => messages.push(structuredClone(message)),
    listen(handle: typeof read) {
      read = handle;
      return () => {
        read = undefined;
      };
    },
    drain() {
      for (const message of messages.splice(0)) read?.(message);
    },
    close() {},
  };
}

function delayed<E extends Events>(
  spec: Source<E>,
  decode?: (name: string, raw: unknown) => unknown,
) {
  const options = setup();
  const session = new AbortController();
  const ports: { page: ReturnType<typeof inbox>; server: ReturnType<typeof inbox> }[] = [];
  const feed = remote(
    spec,
    () => {
      const page = inbox(),
        server = inbox();
      ports.push({ page, server });
      host(
        spec,
        { ...server, send: page.push },
        { clock: options.clock, signal: session.signal },
        decode,
      );
      return { ...page, send: server.push };
    },
    !!decode,
  );
  const live = createClient({ feed }, options);
  return {
    ...options,
    events: live.events.feed,
    status: live.status.feed.getSnapshot,
    ports,
    async start() {
      await Promise.resolve();
      const pair = ports.at(-1)!;
      pair.server.drain();
      return pair;
    },
    end() {
      live.end();
      session.abort();
      expect(options.clock.pending()).toBe(0);
    },
  };
}

test("ignored broadcasts have one outstanding activity notice and expire on a frozen page", async () => {
  const { make, sockets } = network();
  const r = delayed(webSocket("wss://example.org", { count: Number }, { make, limits }));
  try {
    r.events.count.on(() => {});
    const { page, server } = await r.start();
    const socket = sockets[0]!;
    socket.open();
    page.drain();
    server.drain();
    for (let i = 0; i < 32; i++) {
      socket.message('{"event":"other","data":0}');
      await Promise.resolve();
    }
    expect(page.messages).toHaveLength(1);
    page.drain();
    server.drain();
    socket.message('{"event":"other","data":0}');
    await Promise.resolve();
    expect(page.messages).toHaveLength(1);
    r.clock.advance(50);
    expect(socket.closes).toBe(1);
    page.drain();
    expect(r.errors.map((p) => p.code)).toEqual(["overflow"]);
  } finally {
    r.end();
  }
});

function controlled() {
  let attempt!: Attempt, sink!: Sink;
  const r = delayed(
    source(
      {
        owner: "owned",
        create: () => (a) => ({
          start() {
            attempt = a;
            a.ready((s) => {
              sink = s;
              s.joined();
              return () => {};
            });
          },
          stop() {},
        }),
      },
      { count: latest(Number) },
      { limits },
    ),
  );
  return { ...r, attempt: () => attempt, send: (value: number) => sink.receive(value, 1) };
}

for (const decision of ["refused", "minimum", "dead host"] as const) {
  test(`expired samples never publish while draining a prior decision: ${decision}`, async () => {
    const r = controlled();
    try {
      const seen: number[] = [];
      r.events.count.on((value) => seen.push(value));
      const { page, server } = await r.start();
      page.drain();
      r.send(1);
      await Promise.resolve();
      page.drain();
      server.drain();
      r.send(2);
      await Promise.resolve();
      r.send(3);
      await Promise.resolve();
      if (decision === "minimum") {
        r.attempt().retryAfter(60000, "now");
        r.attempt().fail("retry");
      } else if (decision === "refused") r.attempt().fail("refused");
      r.clock.jump(50);
      page.drain();
      expect(seen).toEqual([1]);
      if (decision === "refused") {
        expect(r.status().phase).toBe("refused");
        expect(r.events.count.value.getSnapshot()).toBeUndefined();
        r.clock.advance(60000);
        expect(r.ports).toHaveLength(1);
      } else if (decision === "minimum") expect(r.status().retryAt).toBeGreaterThanOrEqual(60000);
      else {
        expect(r.events.count.status.getSnapshot().freshness).toBe("stale");
        expect(r.errors).toEqual([]);
        r.clock.advance(50);
        expect(r.errors.map((p) => p.code)).toEqual(["overflow"]);
        expect(r.events.count.status.getSnapshot().losses).toBe(1);
      }
    } finally {
      r.end();
    }
  });
}

for (const owner of ["borrowed", "owned"] as const) {
  test(`a remote ${owner} adapter has the same Online.expect policy as a local one`, async () => {
    const feed = source(
      {
        owner,
        create: () => (attempt) => ({
          start() {
            const online = attempt.ready((sink) => {
              sink.joined();
              return () => {};
            });
            online.expect(20);
          },
          stop() {},
        }),
      },
      { count: Number },
    );
    const r = delayed(feed);
    try {
      r.events.count.on(() => {});
      const { page, server } = await r.start();
      page.drain();
      server.drain();
      r.clock.advance(20);
      expect(r.status().phase).toBe(owner === "borrowed" ? "open" : "waiting");
      expect(r.errors.map((error) => error.code)).toEqual(owner === "borrowed" ? [] : ["timeout"]);
    } finally {
      r.end();
    }
  });
}

test("a pending join behind the opening snapshot breaks coverage and reacquires every route", async () => {
  const { make, sockets } = network();
  const r = delayed(
    webSocket(
      "wss://example.org",
      { a: latest(Number), b: latest(Number) },
      {
        make,
        protocol: {
          waitForReady: true,
          read: () => [{ event: "a", data: 1 }, { event: "b", data: 2 }, { type: "ready" }],
        },
      },
    ),
  );
  try {
    r.events.a.on(() => {});
    const { page, server } = await r.start();
    sockets[0]!.open();
    r.events.b.on(() => {});
    sockets[0]!.message("snapshot");
    await Promise.resolve();
    server.drain();
    page.drain();
    server.drain();
    page.drain();
    expect(r.events.b.status.getSnapshot()).toMatchObject({
      phase: "waiting",
      freshness: "stale",
      losses: 1,
    });
    r.clock.advance(125);
    const next = await r.start();
    sockets[1]!.open();
    sockets[1]!.message("snapshot");
    await Promise.resolve();
    next.page.drain();
    expect(r.events.a.value.getSnapshot()).toBe(1);
    expect(r.events.b.value.getSnapshot()).toBe(2);
  } finally {
    r.end();
  }
});

test("a refusal after a missed opening snapshot survives earlier in-flight samples", async () => {
  const wire = testSource({ price: Number, other: Number });
  const r = delayed(wire.source);
  try {
    r.events.price.on(() => {});
    const { page } = await r.start();
    const peer = wire.at(0);
    peer.open();
    r.events.other.on(() => {});
    peer.joins[0]!.receive(4, 1);
    await Promise.resolve();
    peer.fail("refused");
    page.drain();
    expect(r.events.price.value.getSnapshot()).toBeUndefined();
    expect(r.status().phase).toBe("refused");
  } finally {
    r.end();
  }
});

test("a credential refresh does not acquire a cooling membership before its retry", async () => {
  const wire = testSource({ item: keyed(Number) }, { policy: { retryMinMs: 1000, keepMs: 0 } });
  const r = delayed(wire.source);
  try {
    r.events.item("cooling").on(() => {});
    r.events.item("active").on(() => {});
    const { page, server } = await r.start();
    const first = wire.at(0);
    first.open();
    page.drain();
    first.joins[0]!.lost();
    page.drain();
    server.drain();
    first.fail("refresh");
    page.drain();
    r.clock.advance(0);
    const next = await r.start();
    const second = wire.at(1);
    second.open();
    next.page.drain();
    next.server.drain();
    expect(second.joins.map((s) => s.key)).toEqual(["active"]);
    r.clock.advance(500);
    next.server.drain();
    expect(second.joins.map((s) => s.key)).toEqual(["active", "cooling"]);
  } finally {
    r.end();
  }
});

test("holding a lease skips decoding and withdraws proof once, even across a quick remount", async () => {
  const wire = testSource(
    { held: latest(Number), active: Number },
    { policy: { limits, keepMs: 100 } },
  );
  const decoded: string[] = [];
  const r = delayed(wire.source, (name, value) => {
    decoded.push(name);
    return value;
  });
  try {
    const { held, active } = r.events;
    const stop = held.on(() => {});
    active.on(() => {});
    const { page, server } = await r.start();
    const peer = wire.at(0);
    peer.open();
    page.drain();
    const first = peer.joins[0]!;
    first.receive(1, 1);
    await Promise.resolve();
    page.drain();
    expect(held.status.getSnapshot().freshness).toBe("current");
    stop();
    server.drain();
    for (let i = 0; i < 8; i++) first.receive(2, 1);
    const seen: number[] = [];
    held.on((value) => seen.push(value));
    server.drain();
    await Promise.resolve();
    page.drain();
    expect(decoded).toEqual(["held"]);
    expect(held.status.getSnapshot()).toMatchObject({
      phase: "active",
      freshness: "stale",
      losses: 1,
    });
    expect(active.status.getSnapshot()).toMatchObject({ phase: "active", losses: 0 });
    first.receive(3, 1);
    await Promise.resolve();
    page.drain();
    expect(seen).toEqual([3]);
    expect(peer.joins).toHaveLength(2);
    expect(held.status.getSnapshot().freshness).toBe("current");
    server.drain();
    first.receive(4, 1);
    await Promise.resolve();
    r.clock.jump(limits.ageMs);
    page.drain();
    expect(held.status.getSnapshot().freshness).toBe("stale");
    expect(seen).toEqual([3]);
  } finally {
    r.end();
  }
});

test("acknowledging the oldest batch retires its deadline even if the timer runs late", async () => {
  const r = controlled();
  try {
    const seen: number[] = [];
    r.events.count.on((value) => seen.push(value));
    const { page, server } = await r.start();
    page.drain();
    server.drain();
    r.send(1);
    await Promise.resolve();
    r.clock.advance(10);
    page.drain();
    r.send(2);
    await Promise.resolve();
    server.drain();
    r.clock.jump(40);
    r.send(3);
    await Promise.resolve();
    page.drain();
    expect(seen).toEqual([1, 2, 3]);
    expect(r.errors).toEqual([]);
  } finally {
    r.end();
  }
});

test("an expired batch still delivers a channel refusal behind its last sample", async () => {
  const wire = testSource({ price: latest(Number), other: Number }, { policy: { limits } });
  const r = delayed(wire.source);
  try {
    const { price, other } = r.events;
    const seen: number[] = [];
    price.on((value) => seen.push(value));
    other.on(() => {});
    const { page, server } = await r.start();
    const peer = wire.at(0);
    peer.open();
    page.drain();
    server.drain();
    const sink = peer.joins[0]!;
    sink.receive(1, 1);
    await Promise.resolve();
    page.drain();
    server.drain();
    sink.receive(2, 1);
    sink.refuse();
    await Promise.resolve();
    r.clock.jump(50);
    page.drain();
    server.drain();
    page.drain();
    expect(seen).toEqual([1]);
    expect(price.status.getSnapshot().phase).toBe("refused");
    expect(price.value.getSnapshot()).toBeUndefined();
    expect(other.status.getSnapshot().freshness).toBe("stale");
  } finally {
    r.end();
  }
});

test("a frozen reader cannot accumulate unbounded repeated control replies", async () => {
  const r = controlled();
  try {
    r.events.count.on(() => {});
    const { page, server } = await r.start();
    page.drain();
    server.drain();
    for (let n = 0; n < 64; n++) r.attempt().retryAfter(n);
    expect(page.messages.length).toBeLessThan(16);
    expect(r.attempt().signal.aborted).toBe(true);
    page.drain();
    expect(r.errors.map((p) => p.code)).toEqual(["overflow"]);
  } finally {
    r.end();
  }
});

for (const field of ["count", "bytes", "view", "age"] as const) {
  test(`nested worker input cannot bypass the in-flight ${field} limit`, async () => {
    const wire = testSource({ item: Number }, { policy: { limits } });
    const decoded: number[] = [];
    const r = delayed(wire.source, (_, raw) => {
      const n = Number(raw);
      decoded.push(n);
      const next = field === "view" ? new Uint8Array(limits.bytes).subarray(0, 1) : n + 1;
      wire.at(0).joins[0]!.receive(next, field === "bytes" ? limits.bytes : 1);
      if (field === "age") r.clock.jump(limits.ageMs);
      return n;
    });
    try {
      const seen: number[] = [];
      r.events.item.on((value) => seen.push(value));
      const { page, server } = await r.start();
      const peer = wire.at(0);
      peer.open();
      page.drain();
      server.drain();
      peer.joins[0]!.receive(1, 1);
      await Promise.resolve();
      page.drain();
      expect(decoded).toEqual(field === "count" ? [1, 2] : [1]);
      expect(seen).toEqual([]);
      expect(r.errors.map((p) => p.code)).toEqual(["overflow"]);
    } finally {
      r.end();
    }
  });
}

test("a worker charges a short view's full buffer only while its decoder retains it", async () => {
  const decode = (raw: unknown) => {
    const view = raw as Uint8Array;
    return view[0] === 1 ? view.slice() : view;
  };
  const wire = testSource({ item: decode }, { policy: { limits: { ...limits, bytes: 16 } } });
  const r = delayed(wire.source, (_, raw) => decode(raw));
  try {
    const seen: number[] = [];
    r.events.item.on((value) => seen.push(value[0]!));
    const { page, server } = await r.start();
    const peer = wire.at(0);
    peer.open();
    page.drain();
    server.drain();
    const sink = peer.joins[0]!;
    sink.receive(new Uint8Array(16).fill(1).subarray(0, 1));
    sink.receive(new Uint8Array([2]));
    await Promise.resolve();
    page.drain();
    expect(seen).toEqual([1, 2]);
    expect(r.errors).toEqual([]);
    server.drain();
    // An acknowledgement must not release the discarded bytes a second time.
    sink.receive(new Uint8Array(16).subarray(0, 1));
    sink.receive(new Uint8Array([3]));
    await Promise.resolve();
    expect(page.messages).toEqual([["fail", "overflow", undefined]]);
  } finally {
    r.end();
  }
});

test("a nested worker rejection keeps the input charge, not its discarded backing buffer", async () => {
  const wire = testSource(
    { item: Number },
    { policy: { limits: { ...limits, count: 3, bytes: 16 } } },
  );
  const r = delayed(wire.source, (_, raw) => {
    if (raw === 1) wire.at(0).joins[0]!.receive(new Uint8Array(15).subarray(0, 1), 3);
    if (raw instanceof Uint8Array) {
      const failure: unknown = raw.slice();
      throw failure;
    }
    return raw;
  });
  try {
    r.events.item.on(() => {});
    const { page, server } = await r.start();
    const peer = wire.at(0);
    peer.open();
    page.drain();
    server.drain();
    const sink = peer.joins[0]!;
    sink.receive(1, 1);
    sink.receive(2, 12);
    await Promise.resolve();
    expect(page.messages).toEqual([
      [
        "batch",
        [
          [1, 1, 1, 50, true],
          [1, new Uint8Array(1), 3, 50, false],
          [1, 2, 12, 50, true],
        ],
      ],
    ]);
  } finally {
    r.end();
  }
});

test("the worker charges a short view's full storage before decoding", async () => {
  const wire = testSource({ item: Number }, { policy: { limits } });
  let decoded = 0;
  const r = delayed(wire.source, () => ++decoded);
  try {
    r.events.item.on(() => {});
    const { page, server } = await r.start();
    const peer = wire.at(0);
    peer.open();
    page.drain();
    server.drain();
    peer.joins[0]!.receive(new Uint8Array(limits.bytes + 1).subarray(0, 1));
    await Promise.resolve();
    page.drain();
    expect(decoded).toBe(0);
    expect(r.errors.map((problem) => problem.code)).toEqual(["overflow"]);
  } finally {
    r.end();
  }
});

test("a worker cannot send an oversized backing buffer as a decoder failure", async () => {
  const wire = testSource({ item: Number }, { policy: { limits } });
  const failure: unknown = new Uint8Array(limits.bytes + 1).subarray(0, 1);
  const r = delayed(wire.source, () => {
    throw failure;
  });
  try {
    r.events.item.on(() => {});
    const { page, server } = await r.start();
    const peer = wire.at(0);
    peer.open();
    page.drain();
    server.drain();
    peer.joins[0]!.receive(1, 1);
    await Promise.resolve();
    expect(page.messages).toEqual([["fail", "overflow", undefined]]);
  } finally {
    r.end();
  }
});

test("partial input on a held lease skips worker decoding just like a complete value", async () => {
  const wire = testSource({ item: latest(Number) }, { policy: { limits, keepMs: 100 } });
  const decoded: unknown[] = [];
  const r = delayed(wire.source, (_, value) => decoded.push(value));
  try {
    const { item } = r.events;
    const stop = item.on(() => {});
    const { page, server } = await r.start();
    const peer = wire.at(0);
    peer.open();
    page.drain();
    stop();
    server.drain();
    const sink = peer.joins[0]! as Delivery;
    sink.problem("Partial.", 1);
    sink.problem("Partial.", 2);
    sink.problem("Partial.", 3);
    await Promise.resolve();
    page.drain();
    expect(decoded).toEqual([]);
    expect(r.errors).toEqual([]);
    expect(item.status.getSnapshot()).toMatchObject({
      phase: "active",
      freshness: "stale",
      losses: 1,
    });
  } finally {
    r.end();
  }
});

test("stopping from the joining notification also pauses worker decoding", async () => {
  const wire = testSource({ item: Number }, { policy: { limits, keepMs: 100 } });
  const decoded: unknown[] = [];
  const r = delayed(wire.source, (_, raw) => decoded.push(raw));
  try {
    const { item } = r.events;
    const stop = item.on(() => {});
    item.status.subscribe(() => {
      if (item.status.getSnapshot().phase === "joining") stop();
    });
    const { page, server } = await r.start();
    const peer = wire.at(0);
    peer.open();
    page.drain();
    server.drain();
    peer.joins[0]!.receive(1, 1);
    await Promise.resolve();
    page.drain();
    expect(decoded).toEqual([]);
    expect(item.status.getSnapshot().freshness).toBe("stale");
  } finally {
    r.end();
  }
});
