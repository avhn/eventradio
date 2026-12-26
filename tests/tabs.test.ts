import { afterEach, expect, test } from "bun:test";
import fc from "fast-check";
import {
  createClient,
  keyed,
  latest,
  source,
  type Attempt,
  type Clock,
  type Events,
  type Source,
  type Problem,
  type Route,
  type Sink,
  type Stop,
} from "eventradio";
import { local } from "eventradio/local";
import { poll } from "eventradio/poll";
import { schema } from "eventradio/schema";
import { tabs } from "eventradio/tabs";
import { fakeClock } from "eventradio/testing";
import { fromWorker } from "eventradio/worker";
import { graphql, subscription } from "eventradio/graphql";
import { phoenix } from "eventradio/phoenix";
import { pusher } from "eventradio/pusher";
import { signalR } from "eventradio/signalr";
import { host } from "../src/remote.js";
import { network } from "./wire.js";
import { WorkerPeer } from "./worker-peer.js";

const locks = Object.getOwnPropertyDescriptor(navigator, "locks");
const channel = Object.getOwnPropertyDescriptor(globalThis, "BroadcastChannel");
afterEach(() => {
  if (locks) Object.defineProperty(navigator, "locks", locks);
  else Reflect.deleteProperty(navigator, "locks");
  if (channel) Object.defineProperty(globalThis, "BroadcastChannel", channel);
  else Reflect.deleteProperty(globalThis, "BroadcastChannel");
});

function browser(
  options: { slow?: boolean; first?: number; maxKeys?: number; fraction?: number } = {},
) {
  const time = fakeClock([], options.fraction);
  const held = new Map<string, Stop>();
  const channels = new Set<Broadcast>();
  let repeat = false,
    drop = false;
  let current: ReturnType<typeof page>;
  const servers = new Set<{
    name: string;
    page: ReturnType<typeof page>;
    joins: Set<Sink>;
    attempt: Attempt;
    ready: Stop;
    rebuild: Stop;
    live: () => boolean;
  }>();
  const starts: string[] = [];
  const steals: string[] = [];
  const errors: string[] = [];
  const packets: unknown[] = [];

  function page() {
    const pending = new Set<Stop>();
    const state = {
      frozen: false,
      throttled: false,
      run(fn: Stop) {
        if (state.frozen) pending.add(fn);
        else {
          current = state;
          fn();
        }
      },
      wake() {
        state.frozen = false;
        for (const fn of pending) state.run(fn);
        pending.clear();
      },
    };
    return state;
  }
  class Broadcast {
    readonly page = current;
    onmessage?: (event: { data: unknown }) => void;
    constructor(readonly name: string) {
      channels.add(this);
    }
    postMessage(data: unknown) {
      if (!channels.has(this)) throw new Error("The channel has closed.");
      packets.push(data);
      if (drop) {
        drop = false;
        return;
      }
      for (const target of channels) {
        if (target === this || target.name !== this.name) continue;
        const copy = structuredClone(data);
        const send = () =>
          target.page.run(() => {
            if (channels.has(target)) target.onmessage?.({ data: copy });
          });
        time.after(0, send);
        if (repeat) time.after(0, send);
      }
    }
    close() {
      channels.delete(this);
    }
  }
  Object.defineProperty(globalThis, "BroadcastChannel", { value: Broadcast, configurable: true });
  Object.defineProperty(navigator, "locks", {
    configurable: true,
    value: {
      request(
        name: string,
        options: LockOptions,
        grant: (lock: object | null) => Promise<void> | void,
      ) {
        const owner = current;
        return new Promise<void>((resolve, reject) => {
          if (held.has(name) && options.ifAvailable) {
            time.after(0, () => owner.run(() => resolve(grant(null))));
            return;
          }
          if (options.steal) {
            steals.push(name);
            held.get(name)?.();
          }
          const steal = () => owner.run(() => reject(new DOMException("Stolen", "AbortError")));
          held.set(name, steal);
          time.after(0, () =>
            owner.run(() => {
              function release() {
                if (held.get(name) === steal) held.delete(name);
              }
              Promise.resolve(grant({ name })).then(
                () => {
                  release();
                  resolve();
                },
                (cause: Error) => {
                  release();
                  reject(cause);
                },
              );
            }),
          );
        });
      },
    },
  });
  function open(name = "room:A", key = "NOVA") {
    const tab = (current = page());
    const clock: Clock = {
      ...time,
      after(ms, fn) {
        let active = true;
        const stop = time.after(ms, () =>
          tab.run(() => {
            if (active && !tab.throttled) fn();
          }),
        );
        return () => {
          active = false;
          stop();
        };
      },
    };
    const factories: number[] = [];
    const feed = source(
      {
        owner: "owned",
        create: () => (attempt) => {
          factories.push(time.now());
          const server = {
            name,
            page: tab,
            joins: new Set<Sink>(),
            rebuild: attempt.rebuild,
            live: attempt.live,
            attempt,
            ready() {
              attempt.ready((sink) => {
                server.joins.add(sink);
                sink.joined();
                if (options.first !== undefined) sink.receive(options.first);
                return () => {
                  server.joins.delete(sink);
                };
              });
            },
          };
          return {
            start() {
              starts.push(name);
              servers.add(server);
              if (!options.slow) server.ready();
            },
            stop() {
              servers.delete(server);
            },
          };
        },
      },
      { quote: keyed(latest(Number)), count: Number, total: Number },
      { keepMs: 0, maxKeys: options.maxKeys ?? 4096 },
    );
    const problems: Problem[] = [];
    const client = createClient(
      { feed: tabs(feed, { name }) },
      {
        clock,
        onError(p) {
          errors.push(p.message);
          problems.push(p);
        },
      },
    );
    const quote = client.events.feed.quote(key);
    const seen: number[] = [];
    const stop = quote.on((n) => seen.push(n));
    return { name, key, tab, client, quote, seen, stop, problems, factories };
  }
  async function tick(ms = 0) {
    // A lock is released by promise settlement, not by advancing a timer.
    for (let i = 0; i < 5; i++) {
      await Promise.resolve();
      time.advance(i === 1 ? ms : 0);
    }
  }
  function emit(name: string, value: number, key = "NOVA") {
    for (const server of servers)
      if (server.name === name && !server.page.frozen) {
        for (const sink of server.joins)
          if (sink.key === key) server.page.run(() => sink.receive(value));
      }
  }
  async function clean() {
    await tick();
    expect(errors).toEqual([]);
    expect(channels.size).toBe(0);
    expect(held.size).toBe(0);
    expect(servers.size).toBe(0);
    expect(time.pending()).toBe(0);
  }
  return {
    open,
    page: () => (current = page()),
    emit,
    time,
    servers,
    channels,
    held,
    starts,
    steals,
    packets,
    errors,
    clean,
    tick,
    repeat() {
      repeat = true;
    },
    dropNext() {
      drop = true;
    },
  };
}

test("tabs keep one upstream join per requested key and retire the last one", async () => {
  const b = browser();
  const first = b.open();
  const second = b.open();
  const third = b.open("room:A", "");
  await b.tick();
  expect(b.starts).toEqual(["room:A"]);
  const { joins } = [...b.servers][0]!;
  expect([...joins].map((s) => s.key).sort()).toEqual(["", "NOVA"]);
  first.client.events.feed.count.status.subscribe(() => {});
  b.emit("room:A", 42);
  await b.tick();
  expect(first.seen).toEqual([42]);
  expect(second.seen).toEqual([42]);
  expect(third.seen).toEqual([]);
  second.stop();
  third.stop();
  await b.tick();
  expect([...joins].map((s) => s.key)).toEqual(["NOVA"]);
  first.stop();
  await b.tick();
  expect(joins.size).toBe(0);
  for (const item of [first, second, third]) item.client.end();
  await b.clean();
});

test("a revoked membership clears the protected value in all tabs without stopping other events", async () => {
  const b = browser();
  const owner = b.open(),
    follower = b.open();
  await b.tick();
  const counts = [owner, follower].map((item) => item.client.events.feed.count);
  for (const count of counts) count.on(() => {});
  await b.tick();
  const { joins } = [...b.servers][0]!;
  const counter = [...joins].find((sink) => sink.event === "count")!;
  counter.receive(12);
  await b.tick();
  for (const count of counts) expect(count.value.getSnapshot()).toBe(12);
  counter.refuse();
  await b.tick();
  for (const count of counts) {
    expect(count.status.getSnapshot().phase).toBe("refused");
    expect(count.value.getSnapshot()).toBeUndefined();
  }
  expect(b.errors).toHaveLength(2);
  for (const message of b.errors.splice(0)) expect(message).toContain("feed.count");
  expect([...joins].map((sink) => sink.event)).toEqual(["quote"]);
  owner.client.end();
  follower.client.end();
  await b.clean();
});

test("a lost final leave cannot keep an unrequested channel subscribed", async () => {
  const b = browser();
  const owner = b.open(),
    follower = b.open();
  await b.tick();
  const { joins } = [...b.servers][0]!;
  const counts: number[] = [];
  const stop = follower.client.events.feed.count.on((count) => counts.push(count));
  await b.tick();
  expect(joins.size).toBe(2);
  const counter = [...joins].find((sink) => sink.event === "count")!;
  expect(counter.key).toBeUndefined();
  counter.receive(17);
  await b.tick();
  expect(counts).toEqual([17]);
  b.dropNext();
  stop();
  await b.tick(3000);
  const remaining = [...joins].map((sink) => sink.event);
  owner.client.end();
  follower.client.end();
  await b.clean();
  expect(remaining).toEqual(["quote"]);
});

test("a gap on the port makes the receiver stale instead of delivering past the gap", async () => {
  const b = browser();
  const owner = b.open(),
    follower = b.open();
  await b.tick();
  b.emit("room:A", 11);
  await b.tick();
  b.dropNext();
  b.emit("room:A", 12);
  await b.tick();
  b.emit("room:A", 13);
  await b.tick();
  expect(follower.quote.status.getSnapshot()).toMatchObject({
    phase: "active",
    freshness: "stale",
    losses: 1,
  });
  b.emit("room:A", 14);
  await b.tick();
  expect(owner.seen).toEqual([11, 12, 13, 14]);
  expect(follower.seen).toEqual([11, 14]);
  expect(b.starts).toHaveLength(1);
  owner.client.end();
  follower.client.end();
  await b.clean();
});

test("an unresponsive lock holder cannot block a takeover or publish after waking", async () => {
  const b = browser();
  const first = b.open(),
    second = b.open(),
    third = b.open();
  await b.tick();
  b.emit("room:A", 1);
  await b.tick();
  const old = [...b.servers][0]!;
  const previous = [...old.joins][0]!;
  first.tab.frozen = true;
  await b.tick(8000);
  expect(b.steals).toEqual(["eventradio:tabs:2:room:A"]);
  expect(b.starts).toHaveLength(2);
  expect([...b.servers].filter((s) => !s.page.frozen)).toHaveLength(1);
  for (const follower of [second, third]) {
    expect(follower.quote.status.getSnapshot()).toMatchObject({
      phase: "active",
      freshness: "stale",
    });
  }
  b.emit("room:A", 2);
  await b.tick();
  // A socket callback can be the first task to resume, ahead of a lock rejection.
  previous.receive(-1);
  first.tab.wake();
  await b.tick();
  expect(b.servers.size).toBe(1);
  expect(first.quote.status.getSnapshot().freshness).toBe("stale");
  b.emit("room:A", 3);
  await b.tick();
  expect(first.seen).toEqual([1, 3]);
  expect(second.seen).toEqual([1, 2, 3]);
  expect(third.seen).toEqual([1, 2, 3]);
  for (const item of [first, second, third]) item.client.end();
  await b.clean();
});

test("a pending connection cannot resume under a stolen lock before the rejection runs", async () => {
  const b = browser();
  const first = b.open(),
    second = b.open();
  await b.tick();
  const old = [...b.servers][0]!;
  first.tab.frozen = true;
  await b.tick(8000);
  first.tab.frozen = false;
  let live = true;
  first.tab.run(() => {
    live = old.live();
  });
  first.tab.wake();
  await b.tick();
  first.client.end();
  second.client.end();
  await b.clean();
  expect(live).toBe(false);
});

test("a discarded page releases its lock without saying goodbye, so nobody needs to steal", async () => {
  const b = browser();
  const first = b.open(),
    second = b.open(),
    third = b.open();
  await b.tick();
  first.tab.frozen = true;
  b.held.clear();
  await b.tick(8000);
  expect(b.starts).toHaveLength(2);
  expect(b.steals).toEqual([]);
  b.emit("room:A", 4);
  await b.tick();
  expect(second.seen).toEqual([4]);
  expect(third.seen).toEqual([4]);
  first.client.end();
  second.client.end();
  third.client.end();
  await b.clean();
});

test("even a throttled contender can take over a completely silent lock", async () => {
  const b = browser();
  const first = b.open(),
    second = b.open();
  await b.tick();
  first.tab.frozen = true;
  for (let i = 0; i < 2; i++) {
    b.time.jump(60000);
    await b.tick();
  }
  b.emit("room:A", 3);
  await b.tick();
  expect(second.seen).toEqual([3]);
  first.tab.wake();
  await b.tick();
  expect(b.servers.size).toBe(1);
  first.client.end();
  second.client.end();
  await b.clean();
});

test("a background owner can answer foreground probes even when its timers do not run", async () => {
  const b = browser();
  const a = b.open(),
    c = b.open();
  await b.tick();
  a.tab.throttled = true;
  await b.tick(61000);
  expect(b.starts).toEqual(["room:A"]);
  b.emit("room:A", 5);
  b.emit("room:A", 5);
  await b.tick();
  expect(c.seen).toEqual([5, 5]);
  expect(c.quote.status.getSnapshot().losses).toBe(0);
  a.client.end();
  c.client.end();
  await b.clean();
});

test("a planned upstream replacement breaks coverage in every tab and rejoins once", async () => {
  const b = browser();
  const a = b.open(),
    c = b.open();
  await b.tick();
  b.emit("room:A", 5);
  await b.tick();
  const before = [...b.servers][0]!;
  before.rebuild();
  await b.tick();
  expect(b.starts).toHaveLength(2);
  expect(before.joins.size).toBe(0);
  expect([...b.servers][0]!.joins.size).toBe(1);
  for (const item of [a, c]) {
    expect(item.quote.status.getSnapshot()).toMatchObject({
      phase: "active",
      freshness: "stale",
      losses: 1,
    });
  }
  b.emit("room:A", 6);
  await b.tick();
  expect(c.seen).toEqual([5, 6]);
  a.client.end();
  c.client.end();
  await b.clean();
});

test("a follower that goes silent loses its private joins and reattaches on wake", async () => {
  const b = browser();
  const a = b.open(),
    c = b.open("room:A", "OLD");
  await b.tick();
  const { joins } = [...b.servers][0]!;
  expect(joins.size).toBe(2);
  c.tab.frozen = true;
  await b.tick(8000);
  expect(joins.size).toBe(1);
  c.tab.wake();
  await b.tick();
  expect(joins.size).toBe(2);
  b.emit("room:A", 7, "OLD");
  await b.tick();
  expect(c.seen).toEqual([7]);
  a.client.end();
  c.client.end();
  await b.clean();
});

test("old deployments, repeated packets and the previous login cannot deliver into the next one", async () => {
  const b = browser();
  b.repeat();
  const a = b.open(),
    c = b.open();
  await b.tick();
  b.emit("room:A", 9);
  await b.tick();
  expect(c.seen).toEqual([9]);
  expect(b.packets.length).toBeGreaterThan(0);
  for (const packet of b.packets) expect(packet).toMatchObject({ v: 2 });
  const prior = [...b.servers][0]!;
  const stale = [...prior.joins][0]!;
  const other = new BroadcastChannel([...b.channels][0]!.name);
  const leader = b.packets.find((packet) => (packet as { kind: string }).kind === "leader");
  other.postMessage({ ...(leader as object), v: 1, kind: "bye" });
  await b.tick();
  other.close();
  expect(c.quote.status.getSnapshot().losses).toBe(0);
  a.client.end();
  const next = b.open("room:B");
  stale.receive(-1);
  await b.tick();
  expect(c.quote.status.getSnapshot()).toMatchObject({ freshness: "stale", phase: "active" });
  b.emit("room:A", 10);
  b.emit("room:B", 20);
  await b.tick();
  expect(a.seen).toEqual([9]);
  expect(c.seen).toEqual([9, 10]);
  expect(next.seen).toEqual([20]);
  next.client.end();
  c.client.end();
  await b.clean();
});

test("pagehide and freeze release the channel and lock until both lifecycle blocks lift", async () => {
  const b = browser();
  const first = b.open();
  await b.tick();
  b.emit("room:A", 1);
  window.dispatchEvent(new Event("pagehide"));
  document.dispatchEvent(new Event("freeze"));
  await b.clean();
  expect(first.quote.status.getSnapshot().freshness).toBe("stale");
  document.dispatchEvent(new Event("resume"));
  await b.clean();
  window.dispatchEvent(new Event("pageshow"));
  await b.tick();
  expect(b.starts).toHaveLength(2);
  b.emit("room:A", 2);
  expect(first.seen).toEqual([1, 2]);
  first.client.end();
  await b.clean();
});

test("leaving during the first ready callback also retires the opening interval", async () => {
  const b = browser();
  const first = b.open();
  const connection = first.client.status.feed;
  const stop = connection.subscribe(() => {
    if (connection.getSnapshot().phase === "open") window.dispatchEvent(new Event("pagehide"));
  });
  await b.tick();
  stop();
  const prior = connection.getSnapshot().phase;
  window.dispatchEvent(new Event("pageshow"));
  await b.tick();
  b.emit("room:A", 2);
  first.client.end();
  await b.clean();
  expect(prior).toBe("offline");
  expect(first.seen).toEqual([2]);
});

test("without either browser API every listening tab connects directly", async () => {
  for (const missing of ["BroadcastChannel", "locks"]) {
    const b = browser();
    Object.defineProperty(missing === "locks" ? navigator : globalThis, missing, {
      value: undefined,
      configurable: true,
    });
    const a = b.open(),
      c = b.open();
    expect(b.starts).toHaveLength(2);
    b.emit("room:A", 3);
    expect(a.seen).toEqual([3]);
    expect(c.seen).toEqual([3]);
    a.client.end();
    c.client.end();
    await b.clean();
  }
});

for (const decision of ["refused", "complete", "channel"] as const) {
  test(`${decision} reaches every listener before the owner releases its last channel`, async () => {
    const b = browser();
    const clients = [b.open(), b.open(), b.open()];
    try {
      await b.tick();
      b.emit("room:A", 5);
      await b.tick();
      const server = [...b.servers][0]!;
      for (const tab of clients) expect(tab.quote.value.getSnapshot()).toBe(5);
      // The last sample is still in the outgoing batch when access ends.
      b.emit("room:A", 6);
      if (decision === "channel") [...server.joins][0]!.refuse();
      else server.attempt.fail(decision);
      await b.tick();
      await b.tick(15000);
      expect(b.starts).toHaveLength(1);
      for (const { quote, client } of clients) {
        client.pause();
        client.resume();
        quote.on(() => {});
        expect(quote.status.getSnapshot().phase).toBe(
          decision === "complete" ? "ended" : "refused",
        );
        expect(quote.value.getSnapshot()).toBeUndefined();
      }
      expect(b.errors.splice(0)).toHaveLength(decision === "complete" ? 0 : clients.length);
    } finally {
      for (const tab of clients) tab.client.end();
    }
    await b.clean();
  });
}

test("a login denial also stops tabs still waiting for their first ready", async () => {
  const b = browser({ slow: true });
  const a = b.open(),
    c = b.open();
  await b.tick();
  await b.tick(3000);
  [...b.servers][0]!.attempt.fail("refused");
  await b.tick();
  const phases = [a, c].map((t) => t.client.status.feed.getSnapshot().phase);
  a.client.end();
  c.client.end();
  expect(phases).toEqual(["refused", "refused"]);
  expect(b.errors.splice(0)).toHaveLength(2);
  await b.clean();
});

test("a synchronous first sample reaches all waiting tabs, not a later subscriber", async () => {
  const b = browser({ slow: true, first: 12 });
  const a = b.open(),
    c = b.open();
  await b.tick();
  await b.tick(3000);
  [...b.servers][0]!.ready();
  await b.tick();
  const later = b.open();
  await b.tick();
  b.emit("room:A", 13);
  await b.tick();
  for (const tab of [a, c, later]) tab.client.end();
  await b.clean();
  expect([a.seen, c.seen, later.seen]).toEqual([[12, 13], [12, 13], [13]]);
});

for (const from of ["now", "failure"] as const) {
  test(`a successor respects the server minimum measured from ${from}`, async () => {
    const b = browser();
    const a = b.open(),
      c = b.open();
    await b.tick();
    const { attempt } = [...b.servers][0]!;
    attempt.retryAfter(60000, from);
    await b.tick(1000);
    attempt.fail("retry");
    a.client.end();
    await b.tick();
    const due = from === "now" ? 60000 : 61000;
    await b.tick(1000);
    c.client.pause();
    await b.tick();
    c.client.resume();
    await b.tick();
    await b.tick(due - b.time.now() - 1);
    const early = c.factories.slice();
    await b.tick(1);
    c.client.end();
    expect(early).toEqual([]);
    expect(c.factories).toEqual([due]);
    expect(b.errors.splice(0)).toHaveLength(2);
    await b.clean();
  });
}

test("a pause inside the disconnect notification cannot outrun the server minimum", async () => {
  const b = browser();
  const a = b.open(),
    c = b.open();
  await b.tick();
  a.client.status.feed.subscribe(() => {
    if (a.client.status.feed.getSnapshot().phase === "offline") a.client.pause();
  });
  const { attempt } = [...b.servers][0]!;
  attempt.retryAfter(60000);
  attempt.fail("retry");
  await b.tick();
  await b.tick(60000);
  a.client.end();
  c.client.end();
  expect(c.factories).toEqual([60000]);
  b.errors.splice(0);
  await b.clean();
});

test("a successful poll's Retry-After survives the polling tab pausing", async () => {
  const b = browser();
  const reads: number[] = [];
  function open() {
    b.page();
    const feed = poll(
      () => {
        reads.push(b.time.now());
        return { retryAfter: "60", nextMs: 2000 };
      },
      { count: Number },
    );
    const client = createClient({ feed: tabs(feed, { name: "room:A" }) }, { clock: b.time });
    client.events.feed.count.on(() => {});
    return client;
  }
  const a = open();
  await b.tick();
  const c = open();
  await b.tick();
  await b.tick(5000);
  a.pause();
  await b.tick();
  await b.tick(55000);
  a.end();
  c.end();
  await b.clean();
  expect(reads).toEqual([0, 60000]);
});

test("a retry waking first can reacquire a free lock before requesting credentials", async () => {
  const b = browser();
  const a = b.open();
  await b.tick();
  [...b.servers][0]!.attempt.fail("retry");
  b.time.jump(7000);
  await b.tick();
  const phase = a.quote.status.getSnapshot().phase;
  a.client.end();
  expect(a.factories).toEqual([0, 7000]);
  expect(phase).toBe("active");
  expect(b.errors.splice(0)).toHaveLength(1);
  await b.clean();
});

test("a retry waking before the lock rejection cannot call the retired factory", async () => {
  const b = browser();
  const a = b.open(),
    c = b.open();
  await b.tick();
  [...b.servers][0]!.attempt.fail("retry");
  await b.tick();
  a.tab.frozen = true;
  await b.tick(8000);
  expect(c.factories).toHaveLength(1);
  a.tab.wake();
  await b.tick();
  b.emit("room:A", 9);
  await b.tick();
  a.client.end();
  c.client.end();
  expect(a.factories).toEqual([0]);
  expect(c.seen).toEqual([9]);
  expect(b.errors.splice(0)).toHaveLength(2);
  await b.clean();
});

test("the owner reports the original cause locally and sends only the category to peers", async () => {
  const b = browser();
  const a = b.open(),
    c = b.open();
  const cause = { detail: "private connection detail" };
  const log = console.error;
  let logged = false;
  try {
    console.error = () => {
      logged = true;
    };
    await b.tick();
    [...b.servers][0]!.attempt.fail("retry", cause);
    await b.tick();
  } finally {
    console.error = log;
    a.client.end();
    c.client.end();
  }
  expect(logged).toBe(false);
  expect(a.problems).toHaveLength(1);
  expect(a.problems[0]?.cause).toBe(cause);
  expect(c.problems).toMatchObject([{ source: "feed", code: "transport", cause: undefined }]);
  expect(JSON.stringify(b.packets)).not.toContain(cause.detail);
  b.errors.splice(0);
  await b.clean();
});

test("fixed channels do not count against the shared key limit", async () => {
  const b = browser({ maxKeys: 1 });
  const a = b.open();
  const { count, total } = a.client.events.feed;
  count.on(() => {});
  total.on(() => {});
  await b.tick();
  const phases = [count, total, a.quote].map((ch) => ch.status.getSnapshot().phase);
  a.client.end();
  expect(phases).toEqual(["active", "active", "active"]);
  await b.clean();
});

test("a shared worker includes peer-only keys in the first snapshot and each tab validates once", async () => {
  const b = browser();
  const worker = new WorkerPeer();
  function open() {
    b.page();
    const inputs: unknown[] = [];
    const read = schema({
      "~standard": {
        version: 1,
        vendor: "counter",
        validate(raw) {
          inputs.push(raw);
          return { value: Number(raw) + 1 };
        },
      },
    });
    const feed = fromWorker(
      worker.open,
      { quote: keyed(latest(read)) },
      { decode: "worker", keepMs: 0 },
    );
    const client = createClient(
      { market: tabs(feed, { name: "prices:account-42" }) },
      { clock: b.time },
    );
    return { client, inputs, quote: client.events.market.quote };
  }
  const owner = open();
  owner.quote("NOVA").on(() => {});
  await b.tick();
  const peer = open();
  try {
    peer.quote("NOVA").on(() => {});
    const stop = peer.quote("OLD").on(() => {});
    await b.tick();
    stop();
    peer.quote("STAR").on(() => {});
    await b.tick();
    expect(worker.sent[0]).toEqual(["use", "market", false]);
    const routes = new Map<number, Route>();
    for (const command of worker.sent) {
      if (!Array.isArray(command)) continue;
      if (command[0] === "start")
        for (const route of command[3] as Route[]) routes.set(route.id, route);
      if (command[0] === "join") {
        const route = command[1] as Route;
        routes.set(route.id, route);
      }
      if (command[0] === "leave") routes.delete(command[1] as number);
    }
    expect([...routes.values()].map((route) => route.key)).toEqual(["NOVA", "STAR"]);
    worker.reply(["ready", false, Math.max(...routes.keys())]);
    for (const { id, key } of routes.values()) {
      worker.reply(["joined", id]);
      worker.reply(["batch", [[id, key === "NOVA" ? "4" : "8", 3, 5000, true]]]);
    }
    await b.tick();
    expect(owner.inputs).toEqual(["4"]);
    expect(peer.inputs).toEqual(["4", "8"]);
    expect(peer.quote("STAR").value.getSnapshot()).toBe(9);
    expect(peer.quote("STAR").status.getSnapshot().freshness).toBe("current");
  } finally {
    owner.client.end();
    peer.client.end();
  }
  await b.clean();
  expect(worker.stops).toBe(1);
});

test("a local emitter cannot bypass validation in other tabs or transform a value twice", () => {
  browser();
  const bus = local({ count: latest((value) => Number(value) + 1) });
  expect(() => tabs(bus.source, { name: "room:A" })).toThrow(/local/);
});

test("without sharing, a local emitter keeps its original trust boundary", () => {
  browser();
  Object.defineProperty(navigator, "locks", { value: undefined, configurable: true });
  const bus = local({ count: latest((value) => Number(value) + 1) });
  expect(tabs(bus.source, { name: "room:A" })).toBe(bus.source);
});

test("pagehide and freeze outlive the last listener and a pause", async () => {
  const b = browser();
  const a = b.open();
  await b.tick();
  try {
    window.dispatchEvent(new Event("pagehide"));
    document.dispatchEvent(new Event("freeze"));
    a.stop();
    a.quote.on(() => {});
    await b.clean();
    window.dispatchEvent(new Event("pageshow"));
    a.client.pause();
    a.client.resume();
    await b.clean();
    document.dispatchEvent(new Event("resume"));
    await b.tick();
    expect(b.starts).toHaveLength(2);
  } finally {
    a.client.end();
  }
  await b.clean();
});

test("fractional wall milliseconds do not cause fresh messages to expire", async () => {
  const b = browser({ fraction: 0.5 });
  const a = b.open(),
    c = b.open();
  await b.tick();
  await b.tick(28000);
  b.emit("room:A", 5);
  await b.tick();
  a.client.end();
  c.client.end();
  await b.clean();
  expect([b.starts.length, a.seen, c.seen]).toEqual([1, [5], [5]]);
});

for (const action of ["pause", "end"] as const) {
  test(`${action} inside a random draw cannot leak a channel or a lock`, async () => {
    const b = browser();
    b.page();
    const feed = source(
      { owner: "owned", create: () => () => ({ start() {}, stop() {} }) },
      { count: Number },
    );
    const client = createClient(
      { feed: tabs(feed, { name: "room:A" }) },
      {
        clock: {
          ...b.time,
          random() {
            client[action]();
            return 0;
          },
        },
      },
    );
    client.events.feed.count.on(() => {});
    await b.tick(12000);
    client.end();
    await b.clean();
  });
}

test("up to six tabs converge to one owner and deliver each new event once per active login", async () => {
  const step = fc.tuple(
    fc.integer({ min: 0, max: 5 }),
    fc.constantFrom("open", "close", "freeze", "wake", "switch"),
    fc.constantFrom("NOVA", "NOVA:2", ""),
  );
  await fc.assert(
    fc.asyncProperty(fc.array(step, { minLength: 18, maxLength: 48 }), async (steps) => {
      const b = browser();
      const tabs = new Map<number, ReturnType<typeof b.open>>();
      let value = 0;
      try {
        for (const [id, op, key] of steps) {
          const item = tabs.get(id);
          if (!item) tabs.set(id, b.open("room:A", key));
          else if (op === "freeze") item.tab.frozen = true;
          else if (op === "wake") item.tab.wake();
          else if (op === "switch" || op === "close") {
            item.tab.wake();
            item.client.end();
            tabs.delete(id);
            if (op === "switch")
              tabs.set(id, b.open(item.name === "room:A" ? "room:B" : "room:A", key));
          }
          await b.tick();
          await b.tick(9000);
          const awake = [...tabs.values()].filter((t) => !t.tab.frozen);
          const actual = [...b.servers].filter((s) => !s.page.frozen);
          expect(actual.map((s) => s.name).sort()).toEqual(
            [...new Set(awake.map((t) => t.name))].sort(),
          );
          const counts = awake.map((t) => t.seen.length);
          const expected = new Map<string, number>();
          for (const server of actual) {
            const keys = new Set(awake.filter((t) => t.name === server.name).map((t) => t.key));
            expect([...server.joins].map((s) => s.key).sort()).toEqual([...keys].sort());
            for (const key of keys) {
              expected.set(`${server.name}:${key}`, ++value);
              b.emit(server.name, value, key);
            }
          }
          await b.tick();
          for (const [i, tab] of awake.entries()) {
            expect(tab.seen.slice(counts[i])).toEqual([expected.get(`${tab.name}:${tab.key}`)!]);
          }
        }
      } finally {
        for (const item of tabs.values()) {
          item.tab.wake();
          item.client.end();
        }
      }
      await b.clean();
    }),
    { seed: 9604, numRuns: 80 },
  );
});

function workerPort(
  feed: Source<Events>,
  clock: Clock,
  decode?: (event: string, raw: unknown) => unknown,
) {
  const peer = new WorkerPeer();
  const controller = new AbortController();
  host(
    feed,
    {
      send(message) {
        const copy = structuredClone(message);
        queueMicrotask(() => peer.reply(copy));
      },
      close: () => controller.abort(),
      listen(handle) {
        peer.postMessage = (message) => {
          if (Array.isArray(message) && message[0] !== "use") queueMicrotask(() => handle(message));
        };
        return () => controller.abort();
      },
    },
    { clock, signal: controller.signal },
    decode,
  );
  peer.terminate = () => controller.abort();
  return peer.open();
}

const protocols = ["GraphQL", "SignalR", "Phoenix", "Pusher"] as const;
function relay(protocol: (typeof protocols)[number], sharing: boolean, params = () => ({})) {
  const b = browser();
  const { make, sockets } = network();
  const options = { make, keepMs: 0, joinTimeoutMs: 500, retryMinMs: 100 };
  const read = (value: unknown) => {
    if (value === "bad") throw new TypeError("Expected a count.");
    return Number(typeof value === "object" && value && "n" in value ? value.n : value);
  };
  const events = { count: read, total: read };
  const url = "wss://example.org/app/key";
  const operation = subscription("subscription { n }", { decode: read });
  const feed =
    protocol === "GraphQL"
      ? graphql(url, { count: operation, total: operation }, options)
      : protocol === "Phoenix"
        ? phoenix(url, events, { ...options, topic: "news", params })
        : protocol === "Pusher"
          ? pusher(url, events, { ...options, channel: "news" })
          : signalR(url, events, {
              ...options,
              join: ({ event }) => ({ target: event, stream: true }),
            });
  function page(name: string, both = true) {
    b.page();
    const errors: Problem[] = [];
    const seen: number[] = [];
    const source = sharing
      ? tabs(feed, { name })
      : fromWorker(() => workerPort(feed, b.time), events, {
          keepMs: 0,
          joinTimeoutMs: 500,
          retryMinMs: 100,
        });
    const client = createClient(
      { feed: source },
      { clock: b.time, onError: (error) => errors.push(error) },
    );
    const { count, total } = client.events.feed;
    count.on((n) => seen.push(n));
    if (both) total.on((n) => seen.push(n));
    return { client, count, total, errors, seen };
  }
  async function login(name = "first") {
    const pages = [page(name)];
    await b.tick();
    if (sharing) pages.push(page(name));
    await b.tick();
    return pages;
  }
  function open() {
    const socket = sockets.at(-1)!;
    socket.open();
    function send(body: unknown) {
      socket.message(JSON.stringify(body) + (protocol === "SignalR" ? "\x1e" : ""));
    }
    if (protocol === "GraphQL") send({ type: "connection_ack" });
    if (protocol === "SignalR") send({});
    if (protocol === "Pusher")
      send({
        event: "pusher:connection_established",
        data: JSON.stringify({ socket_id: "1.2", activity_timeout: 30 }),
      });
    function id() {
      const text = socket.sent.at(-1);
      if (typeof text !== "string") throw new Error("Expected a text join.");
      return String((JSON.parse(text) as string[])[0]);
    }
    function ticket(index: number) {
      const text = socket.sent[index + 1];
      if (typeof text !== "string") throw new Error("Expected a stream request.");
      const message = JSON.parse(text.replace("\x1e", "")) as { id: string; invocationId: string };
      return message.id ?? message.invocationId;
    }
    function join() {
      if (protocol === "Phoenix")
        send([id(), id(), "news", "phx_reply", { status: "ok", response: {} }]);
      if (protocol === "Pusher")
        send({ event: "pusher_internal:subscription_succeeded", channel: "news", data: {} });
    }
    function sample(n: number) {
      if (protocol === "GraphQL") send({ type: "next", id: ticket(0), payload: { data: { n } } });
      if (protocol === "SignalR") send({ type: 2, invocationId: ticket(0), item: n });
      if (protocol === "Phoenix") send([null, null, "news", "count", n]);
      if (protocol === "Pusher") send({ event: "count", channel: "news", data: n });
    }
    return { socket, send, id, join, sample, ticket };
  }
  return { ...b, login, open, sockets, page };
}

test("only tabs listening to a refused operation see the server error", async () => {
  const b = relay("GraphQL", true);
  const pages = await b.login();
  const other = b.page("first", false);
  try {
    await b.tick();
    const { send, ticket, sample } = b.open();
    await b.tick();
    const errors = [{ message: "Denied." }];
    send({ type: "error", id: ticket(1), payload: errors });
    sample(4);
    await b.tick();
    for (const p of pages) expect(p.errors.map((e) => e.cause)).toEqual([errors]);
    expect(other.errors).toEqual([]);
    expect(other.seen).toEqual([4]);
    expect(other.total.status.getSnapshot().phase).toBe("idle");
  } finally {
    for (const p of [...pages, other]) p.client.end();
  }
  await b.clean();
});

const packed = (messages: unknown[]) =>
  messages.map((message) => JSON.stringify(message) + "\x1e").join("");
async function group(sharing: boolean, keepMs?: number) {
  const b = browser();
  const { make, sockets } = network();
  const events = { Quote: keyed(latest(Number)) };
  const policy = keepMs === undefined ? {} : { keepMs };
  const feed = signalR("wss://example.org/hub", events, {
    ...policy,
    make,
    join: ({ key }) => ({ target: "Join", arguments: [key] }),
    leave: ({ key }) => ({ target: "Leave", arguments: [key] }),
  });
  function page() {
    b.page();
    const errors: Problem[] = [];
    const seen: number[] = [];
    const client = createClient(
      {
        feed: sharing
          ? tabs(feed, { name: "group" })
          : fromWorker(() => workerPort(feed, b.time), events, policy),
      },
      { clock: b.time, onError: (error) => errors.push(error) },
    );
    const red = client.events.feed.Quote("red");
    const listen = () => red.on((price) => seen.push(price));
    return { client, red, errors, seen, listen, stop: listen() };
  }
  const pages = [page()];
  await b.tick();
  if (sharing) pages.push(page());
  await b.tick();
  const socket = sockets[0]!;
  async function send(...messages: unknown[]) {
    socket.message(packed(messages));
    for (let i = 0; i < 4; i++) await b.tick();
  }
  socket.open();
  await send({});
  return {
    ...b,
    pages,
    sockets,
    send,
    calls: () =>
      socket.sent.slice(1).map((text) => {
        const {
          target,
          invocationId,
          arguments: args,
        } = JSON.parse((text as string).slice(0, -1)) as {
          target: string;
          invocationId: string;
          arguments: string[];
        };
        return { target, invocationId, key: args[0] };
      }),
    end: async () => {
      for (const { client } of pages) client.end();
      await b.clean();
    },
  };
}
const price = (value: number) => ({ type: 1, target: "Quote", arguments: ["red", value] });

for (const sharing of [false, true]) {
  const place = sharing ? "two tabs" : "a worker";
  test(`a packed burst for a group reaches every listener through ${place}`, async () => {
    const { pages, send, calls, sockets, end } = await group(sharing);
    const burst = Array.from({ length: 1500 }, (_, i) => price(i));
    await send(...burst, { type: 3, invocationId: calls()[0]!.invocationId });
    await send(...burst);
    for (const { seen, errors, red } of pages) {
      expect(seen).toHaveLength(3000);
      expect(errors).toEqual([]);
      expect(red.status.getSnapshot()).toMatchObject({ phase: "active", freshness: "current" });
    }
    expect(sockets).toHaveLength(1);
    await end();
  });

  test(`a refused group drops its early values and names the cause through ${place}`, async () => {
    const { pages, send, calls, sockets, end } = await group(sharing);
    const { invocationId } = calls()[0]!;
    await send(price(1), { type: 3, invocationId, error: "Not a member." });
    for (const { seen, errors, red } of pages) {
      expect(seen).toEqual([]);
      expect(errors).toMatchObject([{ code: "refused", cause: "Not a member." }]);
      expect(red.status.getSnapshot().phase).toBe("refused");
    }
    expect(sockets).toHaveLength(1);
    await end();
  });

  test(`a quick return during a group join loses nothing through ${place}`, async () => {
    const { pages, send, calls, tick, end } = await group(sharing, 5000);
    for (const page of pages) page.stop();
    await tick();
    for (const page of pages) page.listen();
    await tick();
    const { invocationId } = calls().at(-1)!;
    await send(price(1), { type: 3, invocationId });
    expect(calls()).toHaveLength(1);
    for (const { seen, errors, red } of pages) {
      expect(seen).toEqual([1]);
      expect(errors).toEqual([]);
      expect(red.status.getSnapshot()).toMatchObject({ phase: "active", losses: 0 });
    }
    await end();
  });
}

test("a join behind a leave is sent while the page only keeps its place", async () => {
  const { pages, send, calls, tick, end } = await group(false, 5000);
  const { client, red, seen, stop, listen } = pages[0]!;
  // Another listener keeps the connection open.
  client.events.feed.Quote("blue").on(() => {});
  const asked = () => calls().filter(({ key }) => key === "red");
  const answer = (index: number) => ({ type: 3, invocationId: asked()[index]!.invocationId });
  await send(answer(0));
  stop();
  await tick(5000);
  const again = listen();
  await tick();
  again();
  await tick();
  expect(asked().map(({ target }) => target)).toEqual(["Join", "Leave"]);
  await send(answer(1));
  expect(asked().map(({ target }) => target)).toEqual(["Join", "Leave", "Join"]);
  listen();
  await tick();
  await send(price(9), answer(2));
  expect(seen).toEqual([9]);
  expect(red.status.getSnapshot()).toMatchObject({ phase: "active", freshness: "current" });
  await end();
});

test("a worker replaces an uncloneable join failure without losing the other member", async () => {
  const b = relay("Phoenix", false, () => {
    throw new Proxy(new Error("Private detail."), {});
  });
  const [p] = await b.login();
  try {
    b.open();
    await b.tick();
    expect(p!.errors.map((e) => e.code)).toEqual(["loss", "loss"]);
    for (const e of p!.errors) expect(String(e.cause)).toBe("TypeError: Check the input.");
    await b.tick(50);
    expect(p!.errors.map((e) => e.event)).toEqual(["count", "total", "count", "total"]);
    expect(b.time.draws()).toBe(2);
  } finally {
    p!.client.end();
  }
  await b.clean();
});

for (const sharing of [false, true])
  for (const protocol of protocols) {
    const label = `${protocol} through ${sharing ? "two tabs" : "a worker"}`;
    test(`${label} fences a reconnect and the next login`, async () => {
      const b = relay(protocol, sharing);
      let pages = await b.login();
      try {
        const first = b.open();
        first.join();
        await b.tick();
        first.sample(1);
        await b.tick();
        first.socket.drop();
        await b.tick();
        await b.tick(50);
        expect(b.sockets).toHaveLength(2);
        const second = b.open();
        second.join();
        await b.tick();
        first.sample(9);
        second.sample(2);
        await b.tick();
        for (const p of pages) {
          expect(p.seen).toEqual([1, 2]);
          expect(p.count.status.getSnapshot().losses).toBe(1);
          p.client.end();
        }
        pages = await b.login("second");
        const fresh = b.open();
        fresh.join();
        await b.tick();
        second.sample(8);
        fresh.sample(3);
        await b.tick();
        for (const p of pages) expect(p.seen).toEqual([3]);
      } finally {
        for (const p of pages) p.client.end();
      }
      await b.clean();
    });
    if (protocol === "SignalR")
      test(`${label} preserves a hub denial behind the last stream completion`, async () => {
        const b = relay(protocol, sharing);
        const pages = await b.login();
        try {
          const { socket, ticket } = b.open();
          await b.tick();
          socket.message(
            [
              { type: 2, invocationId: ticket(0), item: 11 },
              { type: 3, invocationId: ticket(0) },
              { type: 3, invocationId: ticket(1) },
              { type: 7, error: "Denied." },
            ]
              .map((value) => JSON.stringify(value) + "\x1e")
              .join(""),
          );
          await b.tick();
          for (const p of pages) {
            expect(p.seen).toEqual([11]);
            expect(p.client.status.feed.getSnapshot().phase).toBe("refused");
          }
        } finally {
          for (const p of pages) p.client.end();
        }
        await b.clean();
      });
    if (protocol === "GraphQL" || protocol === "SignalR") {
      for (const fail of [false, true])
        test(`${label} holds a synchronous result until its write ${fail ? "fails" : "succeeds"}`, async () => {
          const b = relay(protocol, sharing);
          const pages = await b.login();
          try {
            const socket = b.sockets[0]!;
            const write = socket.send.bind(socket);
            socket.send = (frame) => {
              write(frame);
              if (socket.sent.length !== 2 || typeof frame !== "string") return;
              const request = JSON.parse(frame.replace("\x1e", "")) as {
                id: string;
                invocationId: string;
              };
              if (protocol === "GraphQL") {
                socket.message(
                  JSON.stringify({ type: "next", id: request.id, payload: { data: { n: 9 } } }),
                );
                socket.message(JSON.stringify({ type: "complete", id: request.id }));
              } else {
                socket.message(
                  JSON.stringify({ type: 2, invocationId: request.invocationId, item: 9 }) +
                    "\x1e" +
                    JSON.stringify({ type: 3, invocationId: request.invocationId }) +
                    "\x1e",
                );
              }
              if (fail) throw new Error("Write failed.");
            };
            b.open();
            await b.tick();
            for (const p of pages) {
              expect(p.seen).toEqual(fail ? [] : [9]);
              expect(p.count.status.getSnapshot().phase).toBe(fail ? "waiting" : "ended");
            }
          } finally {
            for (const p of pages) p.client.end();
          }
          await b.clean();
        });
    }
    if (protocol === "Phoenix")
      test(`${label} times out a whole join without replacing the connection`, async () => {
        const b = relay(protocol, sharing);
        const pages = await b.login();
        try {
          const { socket, join } = b.open();
          await b.tick();
          await b.tick(500);
          for (const p of pages)
            for (const channel of [p.count, p.total])
              expect(channel.status.getSnapshot().phase).toBe("waiting");
          await b.tick(50);
          expect(b.sockets).toHaveLength(1);
          expect(socket.sent).toHaveLength(3);
          join();
          await b.tick();
          for (const p of pages)
            for (const channel of [p.count, p.total])
              expect(channel.status.getSnapshot().phase).toBe("active");
        } finally {
          for (const p of pages) p.client.end();
        }
        await b.clean();
      });
    test(`${label} keeps the last input ahead of the answer`, async () => {
      const b = relay(protocol, sharing);
      const pages = await b.login();
      try {
        const { join, sample, send, id, ticket } = b.open();
        join();
        await b.tick();
        sample(1);
        const errors = [{ message: "Not available." }];
        if (protocol === "GraphQL") {
          send({ type: "next", id: ticket(0), payload: { errors, data: { n: 2 } } });
          send({ type: "next", id: ticket(0), payload: { errors } });
          send({ type: "complete", id: ticket(0) });
          send({ type: "error", id: ticket(1), payload: errors });
        } else if (protocol === "SignalR") {
          send({ type: 3, invocationId: ticket(0) });
          send({ type: 3, invocationId: ticket(1), error: "Denied." });
        } else if (protocol === "Phoenix") send([id(), null, "news", "phx_close", {}]);
        await b.tick();
        for (const p of pages) {
          expect(p.seen).toEqual(protocol === "GraphQL" ? [1, 2] : [1]);
          if (protocol !== "Pusher") expect(p.count.status.getSnapshot().phase).toBe("ended");
          if (protocol === "GraphQL" || protocol === "SignalR") {
            expect(p.total.status.getSnapshot().phase).toBe("refused");
            expect(p.errors.map((e) => e.code)).toEqual(
              protocol === "GraphQL" ? ["decode", "decode", "refused"] : ["refused"],
            );
            expect(p.errors.at(-1)?.cause).toEqual(protocol === "GraphQL" ? errors : "Denied.");
          }
        }
      } finally {
        for (const p of pages) p.client.end();
      }
      await b.clean();
    });
    if (protocol === "Phoenix" || protocol === "Pusher")
      test(`${label} retries and refuses both room members`, async () => {
        const b = relay(protocol, sharing);
        const pages = await b.login();
        try {
          const { send, id, socket } = b.open();
          await b.tick();
          function deny(permanent: boolean) {
            if (protocol === "Phoenix")
              send([
                id(),
                id(),
                "news",
                "phx_reply",
                { status: "error", response: { reason: permanent ? "forbidden" : "busy" } },
              ]);
            else
              send({
                event: "pusher:subscription_error",
                channel: "news",
                data: { status: permanent ? 403 : 500 },
              });
          }
          deny(false);
          await b.tick();
          for (const p of pages)
            for (const channel of [p.count, p.total])
              expect(channel.status.getSnapshot().phase).toBe("waiting");
          await b.tick(49);
          expect(socket.sent).toHaveLength(1);
          await b.tick(1);
          expect(socket.sent).toHaveLength(2);
          const observed: string[] = [];
          for (const { count, total } of pages)
            count.status.subscribe(() => {
              if (count.status.getSnapshot().phase === "refused")
                observed.push(total.status.getSnapshot().phase);
            });
          deny(true);
          await b.tick();
          expect(observed).toEqual(pages.map(() => "refused"));
          for (const p of pages) {
            for (const channel of [p.count, p.total])
              expect(channel.status.getSnapshot().phase).toBe("refused");
            if (protocol === "Phoenix")
              expect(p.errors.at(-1)?.cause).toEqual({ reason: "forbidden" });
          }
        } finally {
          for (const p of pages) p.client.end();
        }
        await b.clean();
      });
  }

test("shared Pusher activates before delivering a presence roster", async () => {
  const b = browser();
  const { make, sockets } = network();
  const event = "pusher_internal:subscription_succeeded";
  const channel = "presence-room";
  const roster = { presence: { count: 1, ids: ["42"], hash: { "42": {} } } };
  const feed = pusher(
    "wss://example.org/app/key",
    { [event]: latest(Object) },
    {
      make,
      channel,
      keepMs: 0,
      authorize: () => ({ auth: "signed", channel_data: JSON.stringify({ user_id: "42" }) }),
    },
  );
  function page() {
    b.page();
    const errors: Problem[] = [];
    const client = createClient(
      { feed: tabs(feed, { name: "room" }) },
      { clock: b.time, onError: (e) => errors.push(e) },
    );
    const members = client.events.feed[event];
    const seen: unknown[] = [];
    members.on((value) => seen.push([members.status.getSnapshot().phase, value]));
    return { client, seen, errors };
  }
  const owner = page();
  await b.tick();
  const peer = page();
  try {
    await b.tick();
    const socket = sockets[0]!;
    socket.open();
    socket.message(
      JSON.stringify({
        event: "pusher:connection_established",
        data: { socket_id: "7.21", activity_timeout: 30 },
      }),
    );
    await b.tick();
    socket.message(JSON.stringify({ event, channel, data: roster }));
    await b.tick(300);
    for (const p of [owner, peer]) {
      expect(p.seen).toEqual([["active", roster]]);
      expect(p.errors).toEqual([]);
    }
    expect(socket.sent).toHaveLength(1);
  } finally {
    owner.client.end();
    peer.client.end();
  }
  await b.clean();
});

for (const kind of ["worker", "checked worker", "tabs"] as const)
  for (const alone of [false, true]) {
    test(`Realtime denial through ${kind} retires ${alone ? "the last system lease" : "all siblings"} before the diagnostic`, async () => {
      const b = browser();
      const { make, sockets } = network();
      const topic = "realtime:notes";
      const denied = {
        extension: "system",
        status: "error",
        message: "You no longer have permission to read from this Channel topic: notes",
      };
      const events = {
        system: latest((raw: unknown) => (raw as typeof denied).message),
        presence_state: latest(Number),
      };
      const feed = phoenix("wss://example.org/socket", events, { make, topic, keepMs: 0 });
      const checked = kind === "checked worker";
      const decoded: string[] = [];
      function decode(event: string, raw: unknown) {
        decoded.push(event);
        return event === "system" ? `worker:${(raw as typeof denied).message}` : Number(raw);
      }
      function page() {
        b.page();
        const errors: Problem[] = [];
        const source =
          kind === "tabs"
            ? tabs(feed, { name: "notes" })
            : fromWorker(() => workerPort(feed, b.time, checked ? decode : undefined), events, {
                keepMs: 0,
                decode: checked ? "worker" : "page",
              });
        const client = createClient(
          { feed: source },
          { clock: b.time, onError: (e) => errors.push(e) },
        );
        const { system, presence_state: sibling } = client.events.feed;
        const seen: unknown[] = [];
        const stop = system.on((value) => {
          seen.push([
            value,
            system.status.getSnapshot().phase,
            system.value.getSnapshot(),
            sibling.status.getSnapshot().phase,
            sibling.value.getSnapshot(),
          ]);
          stop();
        });
        if (!alone) sibling.on(() => {});
        return { client, seen, errors, system };
      }
      const pages = [page()];
      await b.tick();
      if (kind === "tabs") pages.push(page());
      try {
        await b.tick();
        const socket = sockets[0]!;
        socket.open();
        const ref = kind === "tabs" ? "2" : "1";
        socket.message(
          JSON.stringify([ref, ref, topic, "phx_reply", { status: "ok", response: {} }]),
        );
        await b.tick();
        if (!alone) socket.message(JSON.stringify([ref, null, topic, "presence_state", 7]));
        socket.message(JSON.stringify([ref, null, topic, "system", denied]));
        await b.tick();
        for (const p of pages) {
          expect(p.seen).toEqual([
            [
              checked ? `worker:${denied.message}` : denied.message,
              "refused",
              undefined,
              alone ? "idle" : "refused",
              undefined,
            ],
          ]);
          expect(p.system.status.getSnapshot().phase).toBe("refused");
          expect(p.errors.filter((e) => e.event === "system").map((e) => e.cause)).toEqual([
            denied.message,
          ]);
        }
        if (checked) expect(decoded).toEqual(alone ? ["system"] : ["presence_state", "system"]);
      } finally {
        for (const p of pages) p.client.end();
      }
      await b.clean();
    });
  }

for (const phase of ["active", "waiting"] as const)
  test(`shared Phoenix commits both members before announcing ${phase}`, async () => {
    const b = relay("Phoenix", true);
    const pages = await b.login();
    const snapshots = pages.map(({ count, total }) => {
      const observed: string[] = [];
      count.status.subscribe(() => {
        if (count.status.getSnapshot().phase === phase)
          observed.push(total.status.getSnapshot().phase);
      });
      return observed;
    });
    try {
      const { join, send, id, socket } = b.open();
      join();
      await b.tick();
      if (phase === "waiting") {
        const draws = b.time.draws();
        send([id(), null, "news", "phx_error", {}]);
        await b.tick();
        expect(b.time.draws() - draws).toBe(1);
        await b.tick(49);
        expect(socket.sent).toHaveLength(1);
        await b.tick(1);
        expect(socket.sent).toHaveLength(2);
      }
      expect(snapshots).toEqual([[phase], [phase]]);
    } finally {
      for (const p of pages) p.client.end();
    }
    await b.clean();
  });

for (const expire of [false, true])
  test(`partial GraphQL keeps the worker ${expire ? "deadline after onError" : "decoder and error order"}`, async () => {
    const b = browser();
    const { make, sockets } = network();
    const decoded: unknown[] = [];
    const sequence: unknown[] = [];
    const events = { count: (raw: unknown) => `page:${String((raw as { n: number }).n)}` };
    const source = graphql(
      "wss://example.org/graphql",
      { count: subscription("subscription { n }", { decode: events.count }) },
      { make },
    );
    const feed = fromWorker(
      () =>
        workerPort(source, b.time, (_, raw) => {
          decoded.push(raw);
          return `worker:${String((raw as { n: number }).n)}`;
        }),
      events,
      { decode: "worker", limits: { count: 10, bytes: 10000, ageMs: 100 } },
    );
    const client = createClient(
      { feed },
      {
        clock: b.time,
        onError(e) {
          sequence.push(e.code);
          if (expire && e.code === "decode") b.time.jump(20);
        },
      },
    );
    client.events.feed.count.on((value) => sequence.push(value));
    try {
      await b.tick();
      const socket = sockets[0]!;
      socket.open();
      socket.message('{"type":"connection_ack"}');
      await b.tick();
      const errors = [{ message: "Partial." }];
      for (const data of expire ? [{ n: 3 }] : [null, { n: 3 }])
        socket.message(JSON.stringify({ type: "next", id: "1", payload: { data, errors } }));
      b.time.jump(90);
      await b.tick();
      expect(sequence).toEqual(expire ? ["decode", "overflow"] : ["decode", "decode", "worker:3"]);
      expect(decoded).toEqual([{ n: 3 }]);
    } finally {
      client.end();
    }
    await b.clean();
  });

test("a shared Phoenix decoder failure keeps both events active in each tab", async () => {
  const b = relay("Phoenix", true);
  const pages = await b.login();
  try {
    const { join, send, socket } = b.open();
    join();
    await b.tick();
    send([null, null, "news", "count", "bad"]);
    send([null, null, "news", "total", 7]);
    send([null, null, "news", "count", 8]);
    await b.tick();
    for (const p of pages) {
      expect(p.count.status.getSnapshot()).toMatchObject({ phase: "active", losses: 1 });
      expect(p.errors.map(({ code }) => code)).toEqual(["decode"]);
      expect(p.total.status.getSnapshot()).toMatchObject({ phase: "active", losses: 0 });
      expect(p.seen).toEqual([7, 8]);
    }
    await b.tick(50);
    expect(socket.sent).toHaveLength(1);
    for (const p of pages) expect(p.count.status.getSnapshot().phase).toBe("active");
  } finally {
    for (const p of pages) p.client.end();
  }
  await b.clean();
});

for (const limit of ["count", "bytes"] as const)
  test(`a worker charges a final Realtime notice against ${limit} without losing the denial`, async () => {
    const b = browser();
    const { make, sockets } = network();
    const topic = "realtime:notes";
    const source = phoenix("wss://example.org/socket", { system: String }, { make, topic });
    const feed = fromWorker(
      () => workerPort(source, b.time, () => (limit === "bytes" ? "x".repeat(1024) : "value")),
      { system: String },
      { decode: "worker", keepMs: 0, limits: { count: 1, bytes: 1024, ageMs: 500 } },
    );
    const errors: Problem[] = [];
    const client = createClient(
      { feed },
      { clock: b.time, onError: (error) => errors.push(error) },
    );
    const system = client.events.feed.system;
    const seen: string[] = [];
    system.on((value) => seen.push(value));
    try {
      await b.tick();
      const socket = sockets[0]!;
      socket.open();
      socket.message(
        JSON.stringify(["1", "1", topic, "phx_reply", { status: "ok", response: {} }]),
      );
      await b.tick();
      if (limit === "count") socket.message(JSON.stringify(["1", null, topic, "system", {}]));
      socket.message(
        JSON.stringify([
          "1",
          null,
          topic,
          "system",
          {
            extension: "system",
            status: "error",
            message: "You no longer have permission to read from this Channel topic: notes",
          },
        ]),
      );
      await b.tick();
      expect(seen).toEqual([]);
      expect(system.status.getSnapshot().phase).toBe("refused");
      expect(errors.map((e) => e.code)).toEqual(["refused"]);
    } finally {
      client.end();
    }
    await b.clean();
  });
