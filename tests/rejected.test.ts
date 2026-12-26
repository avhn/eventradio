import { expect, test } from "bun:test";
import { createClient, latest, type Events, type Source } from "eventradio";
import { poll } from "eventradio/poll";
import { refetch } from "eventradio/query";
import { fromStore } from "eventradio/store";
import { tabs } from "eventradio/tabs";
import { faults, testSource } from "eventradio/testing";
import { channels, webSocket } from "eventradio/websocket";
import { host, remote, type Port } from "../src/remote.js";
import { setup } from "./helper.js";
import { network } from "./wire.js";

interface Doc {
  revision: number;
  total: number | null;
}

async function settle() {
  for (let i = 0; i < 30; i++) await Promise.resolve();
}

function numeric(raw: unknown) {
  if (typeof raw !== "number") throw new TypeError("Send a number.");
  return raw;
}

function totals(read: () => Doc) {
  return poll(
    () => Promise.resolve({ nextMs: 1000, change: { event: "count" as const, raw: read() } }),
    { count: latest((raw) => numeric((raw as Doc).total)) },
    { equal: (a, b) => (a as Doc).revision === (b as Doc).revision },
  );
}
type Totals = ReturnType<typeof totals>;

// A port that clones each message and delivers it in a later microtask.
function across<E extends Events>(feed: Source<E>): Source<E> {
  return remote(feed, (attempt) => {
    const listeners: ((message: unknown) => void)[] = [];
    const side = (own: number, other: number): Port => ({
      send(message) {
        const copy: unknown = structuredClone(message);
        queueMicrotask(() => listeners[other]?.(copy));
      },
      listen(handle) {
        listeners[own] = handle;
        return () => {
          listeners[own] = () => {};
        };
      },
      close() {},
    });
    host(feed, side(1, 0), attempt);
    return side(0, 1);
  });
}

for (const [place, wrap] of [
  ["directly", (feed: Totals) => feed],
  ["across a port", (feed: Totals) => across(feed)],
  ["through a shared tab", (feed: Totals) => tabs(feed, { name: "totals" })],
] as const) {
  test(`a repaired document with the same revision arrives ${place}`, async () => {
    const before = Object.getOwnPropertyDescriptor(navigator, "locks");
    const request = (_: string, options: unknown, run: (lock: object) => unknown) =>
      Promise.resolve(run({}));
    Object.defineProperty(navigator, "locks", { value: { request }, configurable: true });
    const options = setup();
    let raw: Doc = { revision: 1, total: 1 };
    const live = createClient({ feed: wrap(totals(() => raw)) }, options);
    try {
      const { count } = live.events.feed;
      count.on(() => {});
      await settle();
      expect(count.value.getSnapshot()).toBe(1);
      raw = { revision: 2, total: null };
      options.clock.advance(1000);
      await settle();
      expect(count.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
      raw = { revision: 2, total: 2 };
      options.clock.advance(1000);
      await settle();
      expect(count.value.getSnapshot()).toBe(2);
      expect(count.status.getSnapshot()).toMatchObject({ freshness: "current", losses: 1 });
      expect(options.errors.map(({ code }) => code)).toEqual(["decode"]);
    } finally {
      live.end();
      if (before) Object.defineProperty(navigator, "locks", before);
      else Reflect.deleteProperty(navigator, "locks");
    }
  });
}

test("a corrupted poll input is asked for again even when its original never changes", async () => {
  for (let seed = 1; seed <= 20; seed++) {
    const options = setup();
    const feed = poll(
      () => Promise.resolve({ nextMs: 1000, change: { event: "count" as const, raw: 5 } }),
      { count: latest(numeric) },
      { equal: Object.is },
    );
    const plan = faults(feed, { seed, corrupt: 0.5 });
    const live = createClient({ feed: plan.source }, options);
    const { count } = live.events.feed;
    count.on(() => {});
    await settle();
    for (let i = 0; i < 60; i++) {
      options.clock.advance(1000);
      await settle();
    }
    expect(count.value.getSnapshot()).toBe(5);
    expect(count.status.getSnapshot().freshness).toBe("current");
    live.end();
  }
});

test("a rejected snapshot is not confirmed by its ETag", async () => {
  const options = setup();
  const asked: (string | undefined)[] = [];
  let known = false;
  const feed = poll(
    ({ cursor }) => {
      asked.push(cursor);
      return Promise.resolve(
        cursor === "v1"
          ? { nextMs: 1000 }
          : { nextMs: 1000, cursor: "v1", change: { event: "count" as const, raw: 7 } },
      );
    },
    {
      count: latest((raw: unknown) => {
        if (!known) throw new TypeError("Load the catalog first.");
        return numeric(raw);
      }),
    },
    { conditional: true },
  );
  const live = createClient({ feed }, options);
  const { count } = live.events.feed;
  count.on(() => {});
  await settle();
  known = true;
  for (let i = 0; i < 2; i++) {
    options.clock.advance(1000);
    await settle();
  }
  expect(asked).toEqual([undefined, undefined, "v1"]);
  expect(count.value.getSnapshot()).toBe(7);
  expect(count.status.getSnapshot().freshness).toBe("current");
  live.end();
});

test("a rejected change clears the ETag that another answer set", async () => {
  const options = setup();
  const asked: (string | undefined)[] = [];
  const feed = poll(
    ({ cursor }) => {
      const turn = asked.push(cursor);
      if (turn === 1)
        return Promise.resolve({
          nextMs: 1000,
          cursor: "v1",
          change: { event: "open" as const, raw: 1 },
        });
      const raw = turn === 2 ? "unreadable" : 2;
      return Promise.resolve({ nextMs: 1000, change: { event: "closed" as const, raw } });
    },
    { open: latest(numeric), closed: latest(numeric) },
    { conditional: true },
  );
  const live = createClient({ feed }, options);
  const { open, closed } = live.events.feed;
  open.on(() => {});
  closed.on(() => {});
  await settle();
  for (let i = 0; i < 2; i++) {
    options.clock.advance(1000);
    await settle();
  }
  expect(asked).toEqual([undefined, "v1", undefined]);
  expect(closed.value.getSnapshot()).toBe(2);
  live.end();
});

test("unreadable messages refresh a query at once, then less and less often", async () => {
  const options = setup();
  let calls = 0;
  const cache = {
    getQueryCache: () => ({ findAll: () => [] }),
    invalidateQueries: () => {
      calls++;
      return Promise.resolve();
    },
  };
  const feed = testSource({ total: latest(numeric) });
  const live = createClient({ feed: feed.source }, options);
  const { total } = live.events.feed;
  const stop = refetch(total, cache, ["total"], { batchMs: 0, spreadMs: 0, when: () => false });
  feed.at(0).open();
  options.clock.advance(0);
  await settle();
  calls = 0;
  async function flood(seconds: number) {
    const start = calls;
    for (let i = 0; i < seconds * 20; i++) {
      feed.raw("total", "unreadable");
      options.clock.advance(50);
      await settle();
    }
    return calls - start;
  }
  feed.raw("total", "unreadable");
  options.clock.advance(0);
  await settle();
  expect(calls).toBe(1);
  expect(await flood(60)).toBeLessThan(10);
  expect(await flood(60)).toBeLessThan(4);
  // The last message before silence is still covered by one more refresh.
  const last = calls;
  options.clock.advance(30_000);
  await settle();
  expect(calls).toBe(last + 1);
  options.clock.advance(120_000);
  await settle();
  expect(calls).toBe(last + 1);
  // A quiet pause ends the slow pace, so the next problem refreshes at once again.
  feed.raw("total", "unreadable");
  options.clock.advance(0);
  await settle();
  expect(calls).toBe(last + 2);
  stop();
  options.clock.advance(60_000);
  await settle();
  expect(calls).toBe(last + 2);
  live.end();
  expect(options.clock.pending()).toBe(0);
});

test("ending the session also ends the pause between query refreshes", async () => {
  const options = setup();
  const feed = testSource({ total: latest(numeric) });
  const live = createClient({ feed: feed.source }, options);
  const cache = {
    getQueryCache: () => ({ findAll: () => [] }),
    invalidateQueries: () => Promise.resolve(),
  };
  refetch(live.events.feed.total, cache, ["total"], { batchMs: 0, spreadMs: 0 });
  feed.at(0).open();
  options.clock.advance(0);
  await settle();
  feed.raw("total", "unreadable");
  options.clock.advance(0);
  await settle();
  feed.raw("total", "unreadable");
  live.end();
  expect(options.clock.pending()).toBe(0);
});

for (const [type, valid] of [
  ["ready", true],
  ["joined", true],
  ["joined", false],
  ["denied", true],
  ["denied", false],
] as const) {
  const kind = `a ${type} frame with data and ${valid ? "its" : "a wrong"} id`;
  test(`${kind} is neither an answer nor an event`, async () => {
    const options = setup();
    const { make, sockets } = network();
    const seen: number[] = [];
    const feed = webSocket(
      "wss://example.org/feed",
      { quote: Number, ready: Number, joined: Number, denied: Number },
      { make, protocol: channels },
    );
    const live = createClient({ feed }, options);
    const { quote, ready, joined, denied } = live.events.feed;
    for (const channel of [quote, ready, joined, denied]) channel.on((n) => seen.push(n));
    const socket = sockets[0]!;
    socket.open();
    await settle();
    const { id } = JSON.parse(socket.sent[0] as string) as { id: number };
    socket.message(JSON.stringify({ type, id: valid ? id : 0, data: 1 }));
    expect(seen).toEqual([]);
    expect(options.errors.map(({ code }) => code)).toEqual(["decode"]);
    expect(quote.status.getSnapshot().phase).not.toBe("refused");
    live.end();
  });
}

test("a new subscription reads a rejected store value once more", () => {
  const options = setup();
  let known = false,
    reads = 0;
  const store = {
    getSnapshot: () => {
      reads++;
      return 5;
    },
    subscribe: () => () => {},
  };
  const decode = (raw: number) => {
    if (!known) throw new TypeError("Load the catalog first.");
    return raw;
  };
  const live = createClient({ store: fromStore(store, { decode, current: () => true }) }, options);
  const { update } = live.events.store;
  const stop = update.on(() => {});
  known = true;
  options.clock.advance(60_000);
  expect(reads).toBe(1);
  expect(update.status.getSnapshot().freshness).toBe("stale");
  stop();
  update.on(() => {});
  expect(reads).toBe(2);
  expect(update.value.getSnapshot()).toBe(5);
  expect(update.status.getSnapshot().freshness).toBe("current");
  live.end();
});

test("a returning listener does not read a repaired store value again", () => {
  const options = setup();
  let raw = -1,
    reads = 0,
    notify = () => {};
  const store = {
    getSnapshot: () => {
      reads++;
      return raw;
    },
    subscribe: (changed: () => void) => {
      notify = changed;
      return () => {};
    },
  };
  const decode = (total: number) => {
    if (total < 0) throw new TypeError("Send a positive total.");
    return { total };
  };
  const live = createClient({ store: fromStore(store, { decode, keepMs: 1000 }) }, options);
  const { update } = live.events.store;
  const stop = update.on(() => {});
  raw = 2;
  notify();
  const repaired = update.value.getSnapshot();
  expect(repaired).toEqual({ total: 2 });
  stop();
  const seen: unknown[] = [];
  update.on((value) => seen.push(value));
  expect(reads).toBe(2);
  expect(seen).toEqual([]);
  expect(update.value.getSnapshot()).toBe(repaired);
  live.end();
});
