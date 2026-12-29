import { socketIO } from "eventradio/socket-io";
import { Peer } from "./socket-io-peer.js";
import { afterEach, expect, spyOn, test } from "bun:test";
import fc from "fast-check";
import { input, values, runs, prototypes } from "./input/cases.js";
import {
  createClient,
  keyed,
  latest,
  source,
  type Adapter,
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
import { sse, type StreamFetch } from "eventradio/sse";
import { tabs } from "eventradio/tabs";
import { fakeClock, testSource } from "eventradio/testing";
import { fromWorker } from "eventradio/worker";
import { graphql, subscription } from "eventradio/graphql";
import { phoenix } from "eventradio/phoenix";
import { pusher } from "eventradio/pusher";
import { signalR } from "eventradio/signalr";
import { identity } from "../src/channel.js";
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
  options: {
    slow?: boolean;
    first?: number;
    maxKeys?: number;
    fraction?: number;
    oldClient?: boolean;
  } = {},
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
    // A source supplied by another installation can run under a 0.8 client.
    if (options.oldClient) Reflect.deleteProperty(identity(client.status.feed).host.gate, "follow");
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

test("the tab owner applies the inherited connection deadline upstream", async () => {
  const b = browser();
  b.page();
  class Policy {
    #timeout = 20;
    get connectTimeoutMs() {
      return this.#timeout;
    }
  }
  const feed = source(
    { owner: "owned", create: () => () => ({ start() {}, stop() {} }) },
    { line: String },
    new Policy(),
  );
  const live = createClient(
    { feed: tabs(feed, { name: "news" }) },
    { clock: b.time, onError() {} },
  );
  live.events.feed.line.on(() => {});
  await b.tick(20);
  const phase = live.status.feed.getSnapshot().phase;
  live.end();
  await b.clean();
  expect(phase).toBe("waiting");
});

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

test("a page that returns during the offline notification resumes a pending login", async () => {
  const b = browser({ slow: true });
  const tab = b.open();
  const { feed } = tab.client.status;
  try {
    await b.tick();
    const stop = feed.subscribe(() => {
      if (feed.getSnapshot().phase === "offline") window.dispatchEvent(new Event("pageshow"));
    });
    window.dispatchEvent(new Event("pagehide"));
    await b.tick();
    stop();
    expect(feed.getSnapshot().phase).toBe("connecting");
    expect(b.servers.size).toBe(1);
    [...b.servers][0]!.ready();
    b.emit("room:A", 3);
    expect(tab.seen).toEqual([3]);
  } finally {
    tab.client.end();
  }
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

for (const [kind, due] of [
  ["wait", 60000],
  ["bye", 60000],
  ["wait", 7000],
] as const) {
  test(`a frozen follower checks the deadline ${due} on a stale ${kind} without replaying data`, async () => {
    const b = browser();
    const owner = b.open(),
      next = b.open();
    await b.tick();
    next.tab.frozen = true;
    b.emit("room:A", 1);
    await b.tick();
    // Leave just one copy of the minimum in the frozen tab's queue.
    if (kind === "bye") b.dropNext();
    [...b.servers][0]!.attempt.retryAfter(due, "now");
    await b.tick();
    if (kind === "wait") b.dropNext();
    owner.client.end();
    await b.tick(8000);
    next.tab.wake();
    await b.tick();
    const state = next.client.status.feed.getSnapshot();
    await b.tick(52000);
    next.client.end();
    await b.clean();
    if (due > 8000) expect(state).toMatchObject({ phase: "waiting", retryAt: due });
    else expect(state.phase).toBe("open");
    expect(next.factories).toEqual([Math.max(8000, due)]);
    expect(next.seen).toEqual([]);
  });
}

test("stale packets only preserve the longest future wait of the current owner", async () => {
  const b = browser();
  const first = b.open(),
    second = b.open(),
    third = b.open();
  await b.tick();
  const leader = () =>
    b.packets.filter((p) => (p as { kind: string }).kind === "leader").at(-1) as object;
  const old = leader();
  first.client.end();
  await b.tick();
  const current = leader();
  await b.tick(8000);
  const other = new BroadcastChannel([...b.channels][0]!.name);
  function send(packet: object, kind: string, body: number) {
    other.postMessage({ ...packet, kind, at: 0, body });
  }
  send(old, "wait", 50000);
  send(old, "bye", 60000);
  send(current, "leader", 70000);
  send(current, "wait", 7000);
  send(current, "bye", 7000);
  send(current, "wait", 1e300);
  send(current, "wait", 12000);
  send(current, "wait", 11000);
  await b.tick();
  other.close();
  expect(third.client.status.feed.getSnapshot().phase).toBe("open");
  second.client.end();
  await b.tick();
  await b.tick(4000);
  third.client.end();
  await b.clean();
  expect(third.factories).toEqual([12000]);
});

test("a pause inside the disconnect notification cannot outrun the server minimum", async () => {
  const b = browser();
  const a = b.open(),
    c = b.open();
  await b.tick();
  a.client.status.feed.subscribe(() => {
    if (a.client.status.feed.getSnapshot().phase === "waiting") a.client.pause();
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

test("every tab shows the retry time of the connection that another tab holds", async () => {
  const b = browser();
  const a = b.open(),
    c = b.open();
  await b.tick();
  const link = (tab: typeof a) => {
    const { phase, retryAt } = tab.client.status.feed.getSnapshot();
    return [phase, retryAt];
  };
  const seen: unknown[] = [];
  c.client.status.feed.subscribe(() => seen.push(link(c)[0]));
  const { attempt } = [...b.servers][0]!;
  attempt.retryAfter(20000);
  attempt.fail("retry");
  await b.tick();
  const late = b.open();
  await b.tick();
  const waiting = [link(a), link(c), link(late)];
  await b.tick(19999);
  const before = b.starts.length;
  await b.tick(1);
  await b.tick();
  const back = [link(a), link(c), link(late)];
  for (const tab of [a, c, late]) tab.client.end();
  for (const state of waiting) expect(state).toEqual(["waiting", 20000]);
  expect(before).toBe(1);
  for (const state of back) expect(state).toEqual(["open", null]);
  expect(seen).toEqual(["waiting", "connecting", "open"]);
  b.errors.splice(0);
  await b.clean();
});

test("a tab follows a slow reconnect without waking on the old retry time", async () => {
  const b = browser({ slow: true });
  const a = b.open(),
    c = b.open();
  await b.tick();
  const first = [a, c].map((tab) => tab.client.status.feed.getSnapshot().phase);
  [...b.servers][0]!.attempt.fail("retry");
  await b.tick();
  const { retryAt } = c.client.status.feed.getSnapshot();
  await b.tick(retryAt! - b.time.now());
  await b.tick(1000);
  const again = [a, c].map((tab) => tab.client.status.feed.getSnapshot());
  for (const tab of [a, c]) tab.client.end();
  expect(first).toEqual(["connecting", "connecting"]);
  for (const state of again)
    expect(state).toEqual({ phase: "connecting", ready: 0, failures: 0, retryAt: null });
  b.errors.splice(0);
  await b.clean();
});

test("a tab looking for a new owner is connecting, then waits for the server minimum", async () => {
  const b = browser();
  const a = b.open(),
    c = b.open();
  await b.tick();
  const seen: unknown[] = [];
  const { status } = c.client;
  status.feed.subscribe(() => {
    const { phase, retryAt } = status.feed.getSnapshot();
    seen.push([phase, retryAt]);
  });
  [...b.servers][0]!.attempt.retryAfter(9000, "now");
  await b.tick();
  a.client.end();
  await b.tick();
  await b.tick(9000);
  c.client.end();
  expect(seen).toEqual([
    ["connecting", null],
    ["waiting", 9000],
    ["connecting", null],
    ["open", null],
  ]);
  b.errors.splice(0);
  await b.clean();
});

test("a tab whose owner freezes before the retry stops waiting and finds a new owner", async () => {
  const b = browser({ slow: true });
  const a = b.open(),
    c = b.open();
  const phase = () => c.client.status.feed.getSnapshot().phase;
  const first = phase();
  await b.tick();
  [...b.servers][0]!.attempt.fail("retry");
  await b.tick();
  const waiting = phase();
  a.tab.frozen = true;
  // The retry time passes without a word from the owner.
  await b.tick(5000);
  const silent = phase();
  await b.tick(2500);
  const searching = phase();
  for (let i = 0; i < 8; i++) await b.tick(1500);
  const { length } = c.factories;
  a.tab.wake();
  for (const tab of [a, c]) tab.client.end();
  expect([first, waiting, silent, searching]).toEqual([
    "connecting",
    "waiting",
    "waiting",
    "connecting",
  ]);
  expect(length).toBeGreaterThan(0);
  b.errors.splice(0);
  await b.clean();
});

test("a tab shows the retry of an owner that runs an earlier version", async () => {
  const b = browser();
  b.page();
  // An owner from 0.8 sends the time of its next retry and never a phase.
  const owner = new BroadcastChannel("eventradio:tabs:2:room:A");
  const release = Promise.withResolvers<void>();
  void navigator.locks.request(
    "eventradio:tabs:2:room:A",
    { ifAvailable: true },
    () => release.promise,
  );
  await b.tick();
  function send(kind: string, body?: unknown) {
    owner.postMessage({ v: 2, from: "old", to: "", at: b.time.now(), kind, seq: 0, body });
    return b.tick();
  }
  const tab = b.open();
  const { feed } = tab.client.status;
  const seen: unknown[] = [];
  const read = () => {
    const { phase, retryAt } = feed.getSnapshot();
    return [phase, retryAt];
  };
  feed.subscribe(() => seen.push(read()));
  await b.tick();
  await send("leader", -Infinity);
  const first = read();
  // A damaged phase must not hide the times that this owner sends.
  await send("link", { phase: "connecting", retryAt: 1e100 });
  await send("link", { phase: "waiting", retryAt: 1e100 });
  await send("link", { phase: "offline", retryAt: 0 });
  await send("link", { phase: "rebuilding", retryAt: false });
  await send("link", { phase: "connecting" });
  await send("wait", 4000.5);
  const waiting = read();
  await b.tick(1500);
  await send("leader", 4000.5);
  await b.tick(1500);
  await send("leader", 4000.5);
  await b.tick(1500);
  await send("leader", 4000.5);
  // The retry is due, so the owner is connecting again.
  const late = read();
  // A phase from the owner says more than the time of a retry.
  await send("link", { phase: "rebuilding", retryAt: null });
  await send("wait", 9000);
  await send("leader", 9000);
  const told = read();
  tab.client.end();
  owner.close();
  release.resolve();
  expect(first).toEqual(["connecting", null]);
  expect(waiting).toEqual(["waiting", 4000.5]);
  expect(late).toEqual(["connecting", null]);
  expect(told).toEqual(["rebuilding", null]);
  expect(seen).toEqual([waiting, late, told]);
  expect(b.starts).toEqual([]);
  await b.clean();
});

test("a client without follow still shares the connection and shows offline during retries", async () => {
  const b = browser({ oldClient: true });
  const both = [b.open(), b.open()];
  const read = () => both.map(({ client }) => client.status.feed.getSnapshot().phase);
  await b.tick();
  const first = read();
  [...b.servers][0]!.attempt.fail("retry");
  await b.tick();
  const down = read();
  await b.tick(125);
  const again = read();
  document.dispatchEvent(new Event("freeze"));
  for (const { client } of both) client.end();
  expect(first).toEqual(["open", "open"]);
  expect(down).toEqual(["offline", "offline"]);
  expect(again).toEqual(first);
  expect(b.starts).toHaveLength(2);
  expect(b.errors.splice(0)).toHaveLength(2);
  await b.clean();
});

test("a timed out poll shows waiting without a deadline in every tab until it settles", async () => {
  const b = browser();
  const read = Promise.withResolvers<{ nextMs: number }>();
  const feed = poll(() => read.promise, { count: Number }, { connectTimeoutMs: 100 });
  function open() {
    b.page();
    const client = createClient(
      { feed: tabs(feed, { name: "room:A" }) },
      { clock: b.time, onError() {} },
    );
    client.events.feed.count.on(() => {});
    return client;
  }
  const clients = [open(), open()];
  await b.tick();
  await b.tick(100);
  clients.push(open());
  await b.tick(1000);
  const waiting = clients.map((client) => client.status.feed.getSnapshot());
  read.resolve({ nextMs: 10000 });
  await b.tick();
  const back = clients.map((client) => client.status.feed.getSnapshot().phase);
  for (const client of clients) client.end();
  await b.clean();
  for (const state of waiting) expect(state).toMatchObject({ phase: "waiting", retryAt: null });
  expect(back).toEqual(["open", "open", "open"]);
});

test("a borrowed client that is down reads offline in every tab", async () => {
  const b = browser();
  const links: Attempt[] = [];
  function open() {
    b.page();
    const feed = source(
      {
        owner: "borrowed",
        create: () => (attempt) => ({ start: () => void links.push(attempt), stop() {} }),
      },
      { count: Number },
    );
    const client = createClient({ feed: tabs(feed, { name: "room:A" }) }, { clock: b.time });
    client.events.feed.count.on(() => {});
    return client;
  }
  const both = [open(), open()];
  await b.tick();
  const read = () => both.map((client) => client.status.feed.getSnapshot().phase);
  const first = read();
  const online = links[0]!.ready((sink) => {
    sink.joined();
    return () => {};
  });
  await b.tick();
  const ready = read();
  online.down();
  await b.tick();
  const down = read();
  for (const client of both) client.end();
  expect(first).toEqual(["offline", "offline"]);
  expect(ready).toEqual(["open", "open"]);
  expect(down).toEqual(["offline", "offline"]);
  expect(links).toHaveLength(1);
  await b.clean();
});

test("a successful poll's Retry-After survives the polling tab pausing, up to a day", async () => {
  for (const [retryAfter, due] of [
    ["60", 60000],
    ["99999999999", 86400000],
  ] as const) {
    const b = browser();
    const reads: number[] = [];
    function open() {
      b.page();
      const feed = poll(
        () => {
          reads.push(b.time.now());
          return { retryAfter, nextMs: 2000 };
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
    expect(c.status.feed.getSnapshot().retryAt).toBe(due);
    b.time.jump(due - 60000);
    await b.tick(55000);
    a.end();
    c.end();
    await b.clean();
    expect(reads).toEqual([0, due]);
  }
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

test("repeated over-limit peer joins leave only the owner's live destination", async () => {
  const b = browser({ maxKeys: 1, slow: true });
  const owner = b.open();
  await b.tick();
  // Capture the owner's delivery map only during its synchronous join.
  const writes = spyOn(Map.prototype, "set");
  let destinations: Map<Sink, unknown>;
  try {
    [...b.servers][0]!.ready();
    const index = writes.mock.calls.findIndex(
      ([sink, entry]) => (sink as Sink)?.event === "quote" && (entry as { local?: boolean })?.local,
    );
    destinations = writes.mock.results[index]!.value as Map<Sink, unknown>;
  } finally {
    writes.mockRestore();
  }
  const peer = b.open("room:A", "EXTRA");
  try {
    await b.tick();
    for (let i = 0; i < 15; i++) await b.tick(1000);
    expect(owner.problems.length).toBeGreaterThan(1);
    expect(owner.problems.every((problem) => problem.code === "overflow")).toBe(true);
    b.emit("room:A", 4);
    expect(owner.seen).toEqual([4]);
    expect([...destinations.keys()].map((sink) => [sink.key, sink.signal.aborted])).toEqual([
      [owner.key, false],
    ]);
  } finally {
    peer.client.end();
    owner.client.end();
    b.errors.splice(0);
    await b.clean();
  }
});

test("a malformed opening command cannot subscribe a peer or disable its limits", async () => {
  const b = browser();
  const owner = b.open();
  await b.tick();
  const { joins } = [...b.servers][0]!;
  const other = new BroadcastChannel([...b.channels][0]!.name);
  const { from: to } = b.packets.find(
    (packet) => (packet as { kind: string }).kind === "leader",
  ) as { from: string };
  const limits = { count: 2, bytes: 4096, ageMs: 50 };
  const route = { event: "quote", id: 1, key: "EXTRA" };
  const commands = [
    ["start", {}, false, [route]],
    ["start", { ...limits, ageMs: Infinity }, false, [route]],
    ["start", limits, false, [route, { ...route, key: "ALIAS" }]],
    ["start", limits, false, [route, { ...route, id: -1 }]],
    ["start", limits, false, [route, { id: 2, event: 1 }]],
  ];
  try {
    for (const [i, body] of commands.entries()) {
      other.postMessage({
        v: 2,
        kind: "data",
        to,
        from: `peer:${i}`,
        at: b.time.now(),
        seq: 1,
        body,
      });
    }
    await b.tick();
    expect([...joins].map((sink) => sink.key)).toEqual(["NOVA"]);
    b.emit("room:A", 4);
    await b.tick();
    expect(owner.seen).toEqual([4]);
  } finally {
    other.close();
    owner.client.end();
  }
  await b.clean();
});

test("a peer cannot open unknown events or excess keys in a shared worker during login", async () => {
  const b = browser();
  b.page();
  const worker = new WorkerPeer();
  const feed = fromWorker(worker.open, { quote: keyed(Number) }, { maxKeys: 1 });
  const owner = createClient({ feed: tabs(feed, { name: "room:A" }) }, { clock: b.time });
  owner.events.feed.quote("NOVA").on(() => {});
  await b.tick();
  const peer = b.open("room:A", "EXTRA");
  try {
    // An older build can have events this owner does not know about.
    peer.client.events.feed.total.on(() => {});
    await b.tick();
    expect(
      worker.sent.filter((message) => Array.isArray(message) && message[0] === "join"),
    ).toEqual([]);
  } finally {
    peer.client.end();
    owner.end();
  }
  await b.clean();
});

test("a worker can become ready between any two commands replacing a pending peer key", async () => {
  const b = browser();
  b.page();
  const worker = new WorkerPeer();
  const events = { count: Number, quote: keyed(Number) };
  const feed = fromWorker(worker.open, events, { maxKeys: 1, keepMs: 0 });
  const owner = createClient({ feed: tabs(feed, { name: "room:A" }) }, { clock: b.time });
  owner.events.feed.count.on(() => {});
  await b.tick();
  const peer = b.open("room:A", "FIRST");
  const wire = testSource(events, { owner: "borrowed" });
  const port = workerPort(wire.source, b.time);
  try {
    await b.tick();
    owner.events.feed.quote("NEXT").on(() => {});
    await b.tick();
    // Replay the opening commands and reconnect after each one to observe every intermediate set.
    const snapshots: (string | undefined)[][] = [];
    for (const command of worker.sent) {
      if (!Array.isArray(command) || command[0] === "use") continue;
      port.postMessage(command);
      await Promise.resolve();
      const upstream = wire.at(0);
      upstream.open();
      snapshots.push(
        upstream.joins
          .filter((sink) => !sink.signal.aborted && sink.event === "quote")
          .map((sink) => sink.key),
      );
      upstream.down();
    }
    expect(snapshots).toEqual([[], ["FIRST"], [], ["NEXT"]]);
  } finally {
    port.terminate();
    peer.client.end();
    owner.end();
  }
  await b.clean();
});

test("a shared worker login refusal also ends waiting peers", async () => {
  const b = browser();
  b.page();
  const worker = new WorkerPeer();
  const feed = fromWorker(worker.open, { quote: keyed(Number) });
  const problems: Problem[] = [];
  const owner = createClient(
    { feed: tabs(feed, { name: "room:A" }) },
    { clock: b.time, onError: (problem) => problems.push(problem) },
  );
  owner.events.feed.quote("NOVA").on(() => {});
  await b.tick();
  const peer = b.open();
  try {
    await b.tick();
    worker.reply(["fail", "refused", undefined]);
    await b.tick(15000);
    expect(owner.status.feed.getSnapshot().phase).toBe("refused");
    expect(peer.client.status.feed.getSnapshot().phase).toBe("refused");
    for (const errors of [problems, peer.problems])
      expect(errors.map((problem) => problem.code)).toEqual(["refused"]);
    expect(worker.stops).toBe(1);
    expect(b.starts).toEqual([]);
    expect(b.errors.splice(0)).toHaveLength(1);
  } finally {
    peer.client.end();
    owner.end();
  }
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

test("a client without a subscription keeps no page listeners, and end removes them", async () => {
  const b = browser();
  b.page();
  let held = 0;
  const spies = [window, document].flatMap((target) => [
    spyOn(target, "addEventListener").mockImplementation(() => void held++),
    spyOn(target, "removeEventListener").mockImplementation(() => void held--),
  ]);
  const adapter: Adapter = { owner: "owned", create: () => () => ({ start() {}, stop() {} }) };
  const feed = source(adapter, { count: Number });
  const client = createClient({ feed: tabs(feed, { name: "room:A" }) }, { clock: b.time });
  try {
    const { count } = client.events.feed;
    expect(held).toBe(0);
    count.on(() => {});
    await b.tick();
    expect(held).toBeGreaterThan(0);
    client.end();
    expect(held).toBe(0);
  } finally {
    client.end();
    for (const spy of spies) spy.mockRestore();
  }
  await b.clean();
});

test("a client resumed while its page is frozen reads offline until the page returns", async () => {
  const b = browser();
  const a = b.open();
  await b.tick();
  const phase = () => a.client.status.feed.getSnapshot().phase;
  const seen: unknown[] = [phase()];
  a.client.pause();
  document.dispatchEvent(new Event("freeze"));
  a.client.resume();
  await b.tick();
  seen.push(phase());
  document.dispatchEvent(new Event("resume"));
  await b.tick();
  seen.push(phase());
  a.client.end();
  await b.clean();
  expect(seen).toEqual(["open", "offline", "open"]);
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

test("a blocked stream redirect backs off in a worker and across sharing tabs", async () => {
  for (const sharing of [false, true]) {
    const b = browser();
    const requests: Parameters<StreamFetch>[1][] = [];
    const pending = Promise.withResolvers<Awaited<ReturnType<StreamFetch>>>();
    const events = { note: String };
    const feed = sse(
      () => ({ url: "https://example.org/news", headers: { "X-Api-Key": "example" } }),
      events,
      {
        fetch: (_, init) => {
          requests.push(init);
          return pending.promise;
        },
      },
    );
    const errors: Problem[] = [];
    function open() {
      b.page();
      const source = sharing
        ? tabs(feed, { name: "news:A" })
        : fromWorker(() => workerPort(feed, b.time), events);
      const client = createClient({ source }, { clock: b.time, onError: (p) => errors.push(p) });
      client.events.source.note.on(() => {});
      return client;
    }
    const clients = sharing ? [open(), open()] : [open()];
    await b.tick();
    pending.resolve({ status: 302, headers: { get: () => null }, body: null });
    await b.tick();
    await b.tick(124);
    for (const client of clients) {
      expect(client.status.source.getSnapshot()).toMatchObject({ phase: "waiting", retryAt: 125 });
      client.end();
    }
    await b.clean();
    expect(requests).toMatchObject([{ redirect: "manual" }]);
    expect(errors.map((p) => p.code)).toEqual(clients.map(() => "transport"));
    expect(errors.some((p) => String(p.cause).includes("redirect"))).toBe(true);
  }
});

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

test("a watched key replaced on open in the owner tab waits for the next SignalR frame", async () => {
  const b = browser();
  b.page();
  const { make, sockets } = network();
  const feed = signalR("/hub", { Quote: keyed(Number) }, { make, keepMs: 0 });
  const live = createClient({ feed: tabs(feed, { name: "prices" }) }, { clock: b.time });
  const { Quote } = live.events.feed;
  const red = Quote("red");
  const seen: number[] = [];
  const stop = red.on(() => {});
  red.status.subscribe(() => {});
  Quote("blue").on(() => {});
  live.status.feed.subscribe(() => {
    if (live.status.feed.getSnapshot().phase !== "open") return;
    stop();
    red.on((n) => seen.push(n));
  });
  await b.tick();
  const socket = sockets[0]!;
  socket.open();
  socket.message(packed([{}, price(1), price(2)]));
  socket.message(packed([price(3)]));
  live.end();
  await b.clean();
  expect(seen).toEqual([3]);
});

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

test("tab packets need a current address, sequence and a complete batch before local decoding", async () => {
  const unchanged = prototypes();
  await fc.assert(
    fc.asyncProperty(input, fc.integer({ min: 0, max: 4 }), async (sample, index) => {
      const b = browser();
      const owner = b.open(),
        follower = b.open();
      await b.tick();
      const other = new BroadcastChannel([...b.channels][0]!.name);
      b.dropNext();
      b.emit("room:A", 7);
      await b.tick();
      expect(follower.seen).toEqual([]);
      const packet = b.packets.at(-1) as { kind: string; seq: number; body: [string, unknown[][]] };
      expect(packet.kind).toBe("data");
      expect(packet.body[0]).toBe("batch");
      const id = packet.body[1][0]![0];
      const raw = values(sample)[index];
      const body = ["batch", [[id, "7", 3, 5000, true]]];
      for (const data of [
        raw,
        { ...packet, body, v: 1 },
        { ...packet, body, to: "unknown" },
        { ...packet, body, seq: packet.seq - 1 },
        { ...packet, body, at: -6000 },
      ])
        other.postMessage(data);
      await b.tick();
      expect(follower.seen).toEqual([]);
      other.postMessage({ ...packet, body });
      await b.tick();
      expect(follower.seen).toEqual([7]);
      other.postMessage({
        ...packet,
        seq: packet.seq + 1,
        body: ["batch", [[id, "8", 3, 5000, true], raw]],
      });
      await b.tick();
      expect(follower.seen).toEqual([7]);
      other.close();
      follower.client.end();
      owner.client.end();
      await b.tick();
      expect(b.time.pending()).toBe(0);
      unchanged();
    }),
    runs(9106),
  );
}, 30000);

test("a damaged command sequence cannot turn a tab notice into a permanent refusal", async () => {
  const b = browser();
  const owner = b.open(),
    follower = b.open();
  await b.tick();
  const other = new BroadcastChannel([...b.channels][0]!.name);
  const leader = b.packets.find((packet) => (packet as { kind: string }).kind === "leader");
  try {
    for (const seq of [-1, 1])
      other.postMessage({ ...(leader as object), kind: "end", seq, body: "refused" });
    await b.tick();
    b.emit("room:A", 7);
    await b.tick();
    expect(follower.seen).toEqual([7]);
  } finally {
    other.close();
    follower.client.end();
    owner.client.end();
  }
  await b.clean();
});

async function sendTabBody(kind: string, body: unknown) {
  const b = browser();
  const owner = b.open(),
    follower = b.open();
  await b.tick();
  const other = new BroadcastChannel([...b.channels][0]!.name);
  b.dropNext();
  b.emit("room:A", 7);
  await b.tick();
  const packet = b.packets.at(-1) as { kind: string; from: string; to: string };
  expect(packet.kind).toBe("data");
  const address =
    kind === "hello" || kind === "present" ? { from: packet.to, to: packet.from } : packet;
  const notice = kind === "data" || kind === "present" ? {} : { seq: 0 };
  other.postMessage({ ...packet, ...address, ...notice, kind, body });
  await b.tick();
  other.close();
  expect(follower.seen).toEqual([]);
  owner.client.end();
  await b.tick();
  await b.tick(60000);
  b.emit("room:A", 8);
  await b.tick();
  follower.client.end();
  expect(follower.seen).toEqual([8]);
  if (kind === "data")
    expect(b.errors.splice(0)).toEqual(["feed reported decode. Check the input."]);
  await b.clean();
}

for (const kind of ["wait", "bye", "leader"]) {
  test(`an unsafe ${kind} deadline cannot prevent takeover`, () => sendTabBody(kind, 1e300));
}

test("a new owner waits for the longest delay that a custom adapter can ask for", async () => {
  const b = browser();
  const a = b.open(),
    c = b.open();
  await b.tick();
  await b.tick(1000);
  const { attempt } = [...b.servers][0]!;
  attempt.retryAfter(Number.MAX_SAFE_INTEGER);
  attempt.fail("retry");
  await b.tick();
  const late = b.open();
  await b.tick();
  const waiting = [a, c, late].map((tab) => tab.client.status.feed.getSnapshot());
  late.client.end();
  a.client.end();
  await b.tick();
  await b.tick(60000);
  const { phase, retryAt } = c.client.status.feed.getSnapshot();
  c.client.end();
  for (const state of waiting)
    expect(state).toMatchObject({ phase: "waiting", retryAt: Number.MAX_SAFE_INTEGER });
  expect([b.starts.length, phase, retryAt]).toEqual([1, "waiting", Number.MAX_SAFE_INTEGER]);
  b.errors.splice(0);
  await b.clean();
});

test("a missing or null link body cannot interrupt the follower", async () => {
  await sendTabBody("link", undefined);
  await sendTabBody("link", null);
});

test("arbitrary tab message bodies cannot inject values or prevent takeover", async () => {
  const unchanged = prototypes();
  await fc.assert(
    fc.asyncProperty(input, fc.integer({ min: 0, max: 4 }), async (sample, index) => {
      const body = values(sample)[index];
      for (const kind of [
        "hello",
        "present",
        "leader",
        "wait",
        "link",
        "end",
        "problem",
        "data",
        "reset",
        "bye",
      ])
        await sendTabBody(kind, body);
      unchanged();
    }),
    runs(9107),
  );
}, 30000);

test("the tab owner applies a network return to its upstream opening", async () => {
  const b = browser();
  b.page();
  let wake: Stop = () => {};
  const attempts: Attempt[] = [];
  const feed = source(
    {
      owner: "owned",
      create: () => (attempt) => ({
        start() {
          attempts.push(attempt);
        },
        stop() {},
      }),
    },
    { line: String },
    { retryOnReturn: true },
  );
  const live = createClient(
    { feed: tabs(feed, { name: "news" }) },
    {
      clock: b.time,
      onError() {},
      lifecycle(controls) {
        wake = controls.wake;
        return () => {};
      },
    },
  );
  live.events.feed.line.on(() => {});
  await b.tick();
  attempts[0]!.fail("retry");
  await b.tick(125);
  wake();
  attempts[1]!.fail("retry");
  await b.tick(125);
  expect(attempts).toHaveLength(3);
  live.end();
  await b.clean();
});

test("a shared heartbeat is emitted and measured only by the tab owner", async () => {
  const b = browser();
  const samples: number[] = [];
  const peers: Peer[] = [];
  function attach() {
    b.page();
    const feed = socketIO(
      () => {
        const peer = new Peer();
        peers.push(peer);
        return peer;
      },
      { count: Number },
      {
        protocol: {
          read: () => undefined,
          heartbeat: { immediate: true, everyMs: 10, confirms: true, frame: () => ["beat"] },
        },
        acks: {
          heartbeat: {
            accept: () => true,
            onRoundTrip(ms) {
              samples.push(ms);
            },
          },
        },
      },
    );
    const live = createClient({ feed: tabs(feed, { name: "live" }) }, { clock: b.time });
    live.events.feed.count.on(() => {});
    return live;
  }
  const a = attach();
  await b.tick();
  const other = attach();
  await b.tick();
  try {
    expect(peers).toHaveLength(1);
    peers[0]!.up();
    await b.tick(3);
    const ack = peers[0]!.writes[0]?.at(-1);
    if (typeof ack !== "function") throw new Error("Missing callback");
    Reflect.apply(ack, undefined, [null]);
    expect(samples).toEqual([3]);
  } finally {
    other.end();
    a.end();
    await b.clean();
  }
});
