import { hashKey, onlineManager, QueryClient, QueryObserver } from "@tanstack/query-core";
import { expect, test } from "bun:test";
import { createClient, latest } from "eventradio";
import { local } from "eventradio/local";
import { refetch, type QueryClient as Cache, type QueryKey } from "eventradio/query";
import { fakeClock, testSource } from "eventradio/testing";
import { recentMessages, watchInbox, watchOpenOrders } from "../examples/recipes/query.js";
import { setup } from "./helper.js";

const key = ["mail", "lee"] as const;
const now = { batchMs: 0, spreadMs: 0 };
const getQueryCache = () => ({ findAll: () => [] });
function queries() {
  return new QueryClient({
    defaultOptions: {
      queries: {
        retry: false,
        staleTime: Infinity,
        gcTime: Infinity,
        networkMode: "always",
      },
    },
  });
}

// Drain Query's fetch, notification and invalidation promises without advancing the clock.
async function settle() {
  for (let i = 0; i < 12; i++) await Promise.resolve();
}

function mailbox() {
  const options = setup();
  const bus = local({ count: latest(Number), notice: Number });
  const live = createClient({ mail: bus.source }, options);
  return { ...options, live, bus, ...live.events.mail };
}

test("quiet ready and a return from idle each refetch active data once, never adjacent or inactive keys", async () => {
  const { clock, live, count, notice } = mailbox();
  const cache = queries();
  cache.setQueryData(key, 100);
  cache.setQueryData([...key, "detail"], 1);
  const other = ["mail", "pat"];
  cache.setQueryData(other, 2);
  let calls = 0;
  const unwatch = new QueryObserver(cache, { queryKey: key, queryFn: () => ++calls }).subscribe(
    () => {},
  );
  const stop = refetch(count, cache, key, { ...now, exact: true });
  refetch(notice, cache, other, now);
  clock.advance(0);
  await settle();
  expect(cache.getQueryData(key)).toBe(1);
  expect(cache.getQueryState([...key, "detail"])?.isInvalidated).toBeFalse();
  expect(cache.getQueryState(other)?.isInvalidated).toBeTrue();
  expect(cache.getQueryState(other)?.fetchStatus).toBe("idle");
  stop();
  clock.advance(100);
  refetch(count, cache, key, { ...now, exact: true });
  clock.advance(0);
  await settle();
  expect(calls).toBe(2);
  unwatch();
  live.end();
});

test("an undefined filter property is omitted before Query matches a prefix", async () => {
  const { clock, count, live } = mailbox();
  const cache = queries();
  const orders = ["orders", { status: "open", page: 2 }];
  const prefix = ["orders", { status: "open", page: undefined }];
  cache.setQueryData(orders, 1);
  await cache.invalidateQueries({ queryKey: prefix });
  expect(cache.getQueryState(orders)?.isInvalidated).toBeFalse();
  refetch(count, cache, prefix, now);
  clock.advance(0);
  await settle();
  expect(cache.getQueryState(orders)?.isInvalidated).toBeTrue();
  live.end();
});

test("nested keys share Query's default hash and keep the values given at registration", async () => {
  const { clock, count, notice, live } = mailbox();
  const filter = { status: "open", page: 2, tags: [{ z: "a", a: [true, null] }], skip: undefined };
  const first = ["orders", filter, { ["__proto__"]: { a: 1 }, 2: true, 10: false }];
  const second = [
    "orders",
    { tags: [{ a: [true, null], z: "a" }], page: 2, status: "open" },
    { 10: false, 2: true },
  ];
  const hash = hashKey(first);
  expect(hashKey(second)).toBe(hash);
  const calls: string[] = [];
  const cache: Cache = {
    getQueryCache,
    invalidateQueries({ queryKey }) {
      calls.push(JSON.stringify(queryKey));
      return Promise.resolve();
    },
  };
  refetch(count, cache, first, now);
  filter.tags[0]!.a[0] = false;
  filter.page++;
  first.length = 0;
  refetch(notice, cache, second, now);
  clock.advance(0);
  await settle();
  expect(calls).toEqual([hash]);
  live.end();
});

test("a prefix waits for every joined first fetch and refreshes active lists once more", async () => {
  const { clock, live, bus, count } = mailbox();
  const cache = queries();
  const list = (page: number) => ["orders", { page, status: "open" }];
  const closed = ["orders", { status: "closed" }];
  cache.setQueryData(closed, 1);
  cache.setQueryData(list(1), 0);
  cache.setQueryData(list(4), 0);
  let reads = 0;
  const stop = new QueryObserver(cache, {
    queryKey: list(1),
    queryFn: () => ++reads,
  }).subscribe(() => {});
  refetch(count, cache, ["orders", { status: "open", page: undefined }], now);
  clock.advance(0);
  await settle();
  expect(reads).toBe(1);
  const pages = [2, 3].map((page) => {
    const first = Promise.withResolvers<number>();
    let calls = 0;
    const unwatch = new QueryObserver(cache, {
      queryKey: list(page),
      queryFn: () => (++calls === 1 ? first.promise : 125),
    }).subscribe(() => {});
    return { first, unwatch };
  });
  bus.emit("count", 125);
  clock.advance(0);
  expect(reads).toBe(2);
  for (const { first } of pages) {
    expect(reads).toBe(2);
    first.resolve(100);
    await settle();
    clock.advance(0);
  }
  await settle();
  clock.advance(0);
  expect(reads).toBe(3);
  expect(cache.getQueryData(list(2))).toBe(125);
  expect(cache.getQueryData(list(3))).toBe(125);
  expect(cache.getQueryState(list(4))?.isInvalidated).toBeTrue();
  expect(cache.getQueryState(list(4))?.fetchStatus).toBe("idle");
  expect(cache.getQueryState(closed)?.isInvalidated).toBeFalse();
  for (const { unwatch } of pages) unwatch();
  stop();
  live.end();
});

test("an inactive first fetch cannot trigger another refresh of active siblings", async () => {
  const { clock, count, live } = mailbox();
  const cache = queries();
  const first = Promise.withResolvers<number>();
  const inactive = cache.fetchQuery({ queryKey: ["mail", "pat"], queryFn: () => first.promise });
  cache.setQueryData(key, 0);
  let calls = 0;
  const stop = new QueryObserver(cache, {
    queryKey: key,
    queryFn: () => ++calls,
  }).subscribe(() => {});
  refetch(count, cache, ["mail"], now);
  clock.advance(0);
  await settle();
  clock.advance(0);
  expect(calls).toBe(1);
  expect(cache.getQueryState(["mail", "pat"])?.isInvalidated).toBeTrue();
  first.resolve(1);
  await inactive;
  stop();
  live.end();
});

test("one rejected list cannot hide a change from another list still loading", async () => {
  const { clock, count, live, errors } = mailbox();
  const cache = queries();
  const first = Promise.withResolvers<number>();
  const cause = new Error("Failed to read the other list.");
  const other = ["mail", "pat"];
  cache.setQueryData(other, 0);
  let reads = 0;
  const stop = new QueryObserver(cache, {
    queryKey: key,
    queryFn: () => (++reads === 1 ? first.promise : 125),
  }).subscribe(() => {});
  const stopOther = new QueryObserver(cache, {
    queryKey: other,
    queryFn: () => Promise.reject(cause),
  }).subscribe(() => {});
  refetch(count, cache, ["mail"], now);
  clock.advance(0);
  await settle();
  clock.advance(0);
  first.resolve(100);
  await settle();
  clock.advance(0);
  await settle();
  expect(cache.getQueryData(key)).toBe(125);
  expect(errors).toMatchObject([{ code: "refresh", cause }]);
  stopOther();
  stop();
  live.end();
});

test("an exact binding alone never expands to another binding's prefix", async () => {
  const { clock, count, notice, live, bus } = mailbox();
  const cache = queries();
  cache.setQueryData(key, 0);
  let calls = 0;
  const stop = new QueryObserver(cache, {
    queryKey: key,
    queryFn: () => ++calls,
  }).subscribe(() => {});
  refetch(count, cache, ["mail"], { ...now, exact: true });
  refetch(notice, cache, ["mail"], now);
  clock.advance(0);
  await settle();
  expect(calls).toBe(1);
  bus.emit("count", 1);
  clock.advance(0);
  await settle();
  expect(calls).toBe(1);
  bus.emit("notice", 1);
  clock.advance(0);
  await settle();
  expect(calls).toBe(2);
  stop();
  live.end();
});

test("stopping a prefix during the cache check leaves only exact demand", async () => {
  const { clock, count, notice, live } = mailbox();
  const calls: boolean[] = [];
  const cache: Cache = {
    getQueryCache: () => ({
      findAll({ exact }) {
        if (!exact) stop();
        return [];
      },
    }),
    invalidateQueries({ exact }) {
      calls.push(exact);
      return Promise.resolve();
    },
  };
  refetch(count, cache, key, { ...now, exact: true });
  const stop = refetch(notice, cache, key, now);
  clock.advance(0);
  await settle();
  expect(calls).toEqual([true]);
  live.end();
});

test("a revision hint compares with the actual cache and filters changes, not ready", async () => {
  const { clock, notice, live, bus } = mailbox();
  const cache = queries();
  let revision = 12,
    calls = 0;
  cache.setQueryData(key, revision);
  const stop = new QueryObserver(cache, {
    queryKey: key,
    queryFn() {
      calls++;
      return revision;
    },
  }).subscribe(() => {});
  refetch(notice, cache, key, { ...now, when: (n) => n > (cache.getQueryData<number>(key) ?? 0) });
  clock.advance(0);
  await settle();
  bus.emit("notice", 12);
  clock.advance(0);
  expect(calls).toBe(1);
  revision++;
  bus.emit("notice", revision);
  clock.advance(0);
  await settle();
  expect(cache.getQueryData(key)).toBe(13);
  bus.emit("notice", revision);
  clock.advance(0);
  expect(calls).toBe(2);
  stop();
  live.end();
});

for (const reason of ["change", "hint", "loss", "timeout"]) {
  test(`a ${reason} while the first fetch has no data requires a trailing read even with no more events`, async () => {
    const time = setup();
    const { clock } = time;
    const wire = testSource({ count: Number }, { owner: "borrowed" });
    const live = createClient({ mail: wire.source }, time);
    const cache = queries();
    const first = Promise.withResolvers<number>();
    let calls = 0;
    const stop = new QueryObserver(cache, {
      queryKey: key,
      enabled: false,
      queryFn: () => 0,
    }).subscribe(() => {});
    refetch(live.events.mail.count, cache, key, {
      ...now,
      when: (n) => reason !== "hint" || n > 100,
    });
    wire.at(0).open();
    clock.advance(0);
    await settle();
    const unwatch = new QueryObserver(cache, {
      queryKey: key,
      queryFn: () => (++calls === 1 ? first.promise : 125),
    }).subscribe(() => {});
    if (reason === "loss") wire.at(0).down();
    else wire.emit("count", 125);
    clock.advance(0);
    expect(calls).toBe(1);
    if (reason === "timeout") {
      clock.advance(30001);
      expect(time.errors).toMatchObject([{ code: "timeout", event: "count" }]);
      expect(calls).toBe(1);
    }
    first.resolve(100);
    await settle();
    clock.advance(0);
    await settle();
    expect(cache.getQueryData(key)).toBe(125);
    expect(calls).toBe(2);
    unwatch();
    stop();
    live.end();
  });
}

test("a stream of changes across channels shares one fixed, jittered deadline and one trailing call", async () => {
  const clock = fakeClock([0.5, 0.01]);
  const bus = local({ a: Number, b: Number });
  const live = createClient({ bus: bus.source }, { clock });
  const calls: QueryKey[] = [];
  const first = Promise.withResolvers<void>();
  const cache: Cache = {
    getQueryCache,
    invalidateQueries(filters, options) {
      expect(filters).toEqual({ queryKey: key, exact: false, refetchType: "active" });
      expect(options).toEqual({ cancelRefetch: true, throwOnError: true });
      calls.push(filters.queryKey);
      return calls.length === 1 ? first.promise : Promise.resolve();
    },
  };
  const copy: string[] = [...key];
  refetch(live.events.bus.a, cache, copy);
  refetch(live.events.bus.b, cache, key);
  copy[1] = "pat";
  for (let i = 0; i < 149; i++) {
    clock.advance(1);
    bus.emit(i % 2 ? "a" : "b", i);
  }
  expect(calls).toEqual([]);
  clock.advance(1);
  expect(calls).toEqual([key]);
  for (let i = 0; i < 500; i++) bus.emit("a", i);
  clock.advance(27);
  expect(calls).toHaveLength(1);
  first.resolve();
  await settle();
  clock.advance(0);
  expect(calls).toEqual([key, key]);
  expect(clock.draws()).toBe(2);
  live.end();
});

test("a precautionary call never schedules another precautionary call for a pending query", async () => {
  const { clock, live, count } = mailbox();
  let calls = 0;
  refetch(
    count,
    {
      getQueryCache: () => ({
        findAll: () => [{ state: { data: undefined }, promise: Promise.resolve(100) }],
      }),
      invalidateQueries() {
        calls++;
        return Promise.resolve();
      },
    },
    key,
    now,
  );
  for (let i = 0; i < 5; i++) {
    clock.advance(0);
    await settle();
  }
  expect(calls).toBe(2);
  live.end();
});

test("loss, same-interval repair and a new ready are remembered without needing a change", async () => {
  const options = setup();
  const wire = testSource({ count: Number }, { owner: "borrowed" });
  const live = createClient({ mail: wire.source }, options);
  const { count } = live.events.mail;
  let calls = 0;
  refetch(
    count,
    {
      getQueryCache,
      invalidateQueries() {
        calls++;
        return Promise.resolve();
      },
    },
    key,
    { ...now, when: () => false },
  );
  const peer = wire.at(0);
  peer.open();
  options.clock.advance(0);
  await settle();
  peer.joins[0]!.lost();
  options.clock.advance(0);
  await settle();
  expect(calls).toBe(2);
  options.clock.advance(125);
  await settle();
  expect(count.status.getSnapshot().ready).toBe(1);
  expect(calls).toBe(3);
  peer.down();
  peer.open();
  options.clock.advance(0);
  await settle();
  expect(calls).toBe(4);
  live.end();
});

test("stopping one binding drops only its intent and a pause spreads the next batch again", async () => {
  const clock = fakeClock([0, 0, 0, 0.5]);
  const bus = local({ a: Number, b: Number });
  const live = createClient({ bus: bus.source }, { clock });
  let calls = 0;
  const cache: Cache = {
    getQueryCache,
    invalidateQueries() {
      calls++;
      return Promise.resolve();
    },
  };
  const stop = refetch(live.events.bus.a, cache, key);
  refetch(live.events.bus.b, cache, key);
  clock.advance(25);
  await settle();
  bus.emit("a", 1);
  stop();
  stop();
  clock.advance(25);
  expect(calls).toBe(1);
  bus.emit("b", 1);
  live.pause();
  clock.advance(1000);
  live.resume();
  clock.advance(149);
  expect(calls).toBe(1);
  clock.advance(1);
  expect(calls).toBe(2);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("an unsettled call keeps its slot across timeouts, stops, rebinds and account changes", async () => {
  const a = mailbox();
  const calls: QueryKey[] = [];
  const first = Promise.withResolvers<void>();
  const cache: Cache = {
    getQueryCache,
    invalidateQueries({ queryKey }) {
      calls.push(queryKey);
      return calls.length === 1 ? first.promise : new Promise<void>(() => {});
    },
  };
  for (let i = 0; i < 5; i++) {
    const stop = refetch(a.count, cache, key, now);
    a.clock.advance(31_000);
    stop();
  }
  expect(calls).toEqual([key]);
  expect(a.errors).toMatchObject([{ code: "timeout", source: "mail", event: "count" }]);
  expect(a.errors[0]!.message).toMatch(/mail.count.*(?:query|cache|refresh)/i);
  expect(a.errors[0]!.message).not.toContain("lee");
  a.live.end();
  const b = mailbox();
  for (let i = 0; i < 5; i++) refetch(b.count, cache, [i], now);
  b.clock.advance(0);
  expect(calls).toEqual([key, [0], [1], [2]]);
  first.reject(new Error("Late error."));
  await settle();
  b.clock.advance(0);
  expect(calls).toEqual([key, [0], [1], [2], [3]]);
  expect(a.errors).toHaveLength(1);
  expect(b.errors).toEqual([]);
  b.live.end();
  expect(b.clock.pending()).toBe(0);
});

test("a failed refresh reports once without a retry, including a synchronous throw", async () => {
  const { clock, count, live, bus, errors } = mailbox();
  const cause = new Error("Refresh failed.");
  let calls = 0;
  refetch(
    count,
    {
      getQueryCache,
      invalidateQueries() {
        if (++calls === 1) throw cause;
        return Promise.reject(cause);
      },
    },
    key,
    now,
  );
  clock.advance(1000);
  bus.emit("count", 1);
  clock.advance(1000);
  await settle();
  expect(calls).toBe(2);
  expect(errors).toMatchObject(
    [1, 2].map(() => ({ source: "mail", event: "count", code: "refresh", cause })),
  );
  live.end();
});

test("ending during the cache read, before the batch or while it runs fences later work", async () => {
  for (const when of ["before", "read", "pending"]) {
    const a = mailbox();
    let calls = 0;
    const pending = Promise.withResolvers<void>();
    refetch(
      a.notice,
      {
        getQueryCache: () => ({
          findAll() {
            if (when === "read") a.live.end();
            return [];
          },
        }),
        invalidateQueries() {
          calls++;
          return pending.promise;
        },
      },
      key,
      now,
    );
    if (when !== "before") a.clock.advance(0);
    a.bus.emit("notice", 3);
    a.live.end();
    pending.reject(new Error("Retired."));
    await pending.promise.catch(() => {});
    a.clock.advance(60_000);
    expect(calls).toBe(when === "pending" ? 1 : 0);
    expect(a.errors).toEqual([]);
    expect(a.clock.pending()).toBe(0);
  }
});

test("ambiguous schedules and oversized or non-finite keys fail before adding demand", () => {
  const { live, count } = mailbox();
  const cache = queries();
  const cycle: { self?: QueryKey } = {};
  cycle.self = [cycle];
  let deep: QueryKey = [1];
  for (let i = 1; i < 8; i++) deep = [deep];
  for (const invalid of [
    [NaN],
    [Infinity],
    [{ page: [Infinity] }],
    ["x".repeat(2048)],
    [{ tag: "é".repeat(1020) }],
    Array.from({ length: 33 }, () => 0),
    [{ tags: Array.from({ length: 31 }, () => 0) }],
    [deep],
    [cycle],
    [new Date()],
    [undefined],
    [{ id: 1n }],
    [() => 1],
  ])
    expect(() => refetch(count, cache, invalid as QueryKey)).toThrow("mail.count");
  expect(() => refetch(count, cache, [], { batchMs: -1 })).toThrow("mail.count");
  expect(count.status.getSnapshot().phase).toBe("idle");
  const remove = refetch(count, cache, [0]);
  expect(() => refetch(count, cache, [0], now)).toThrow("mail.count");
  for (let i = 1; i < 1024; i++) refetch(count, cache, [i]);
  expect(() => refetch(count, cache, [1024])).toThrow("mail.count");
  remove();
  refetch(count, cache, [1024]);
  live.end();
});

test("a static query stays idle and an old session cannot overwrite the next login's result", async () => {
  const a = mailbox();
  const b = mailbox();
  const old = queries(),
    fresh = queries();
  const pending = Promise.withResolvers<number>();
  old.setQueryData(key, 0);
  fresh.setQueryData(key, 10);
  const stopA = new QueryObserver(old, { queryKey: key, queryFn: () => pending.promise }).subscribe(
    () => {},
  );
  let calls = 0;
  const stopB = new QueryObserver(fresh, {
    queryKey: key,
    staleTime: "static",
    queryFn: () => ++calls,
  }).subscribe(() => {});
  refetch(a.count, old, key, now);
  a.clock.advance(0);
  expect(old.getQueryState(key)?.fetchStatus).toBe("fetching");
  a.bus.emit("count", 1);
  a.live.end();
  refetch(b.count, fresh, key, now);
  b.clock.advance(0);
  a.bus.emit("count", 2);
  pending.resolve(100);
  await settle();
  expect(old.getQueryData(key)).toBe(100);
  expect(fresh.getQueryData(key)).toBe(10);
  expect(fresh.getQueryState(key)?.isInvalidated).toBeTrue();
  expect(calls).toBe(0);
  expect(a.clock.pending()).toBe(0);
  stopA();
  stopB();
  b.live.end();
});

test("timeout and rebind keep the same key blocked until settlement, then only live work runs", async () => {
  const { clock, live, notice, errors, bus } = mailbox();
  const first = Promise.withResolvers<void>();
  let calls = 0;
  const cache: Cache = {
    getQueryCache,
    invalidateQueries: () => (++calls === 1 ? first.promise : Promise.resolve()),
  };
  const stop = refetch(notice, cache, key, now);
  clock.advance(30_000);
  expect(errors).toMatchObject([{ code: "timeout" }]);
  stop();
  refetch(notice, cache, key, now);
  bus.emit("notice", 1);
  clock.advance(100);
  expect(calls).toBe(1);
  first.reject(new Error("Too late."));
  await settle();
  expect(calls).toBe(2);
  expect(errors).toHaveLength(1);
  live.end();
});

test("pausing clears the unreadable message timer without a late extra refresh", async () => {
  const time = setup();
  const wire = testSource({ count: (raw) => (typeof raw === "number" ? raw : undefined) });
  const live = createClient({ mail: wire.source }, time);
  let calls = 0;
  const cache: Cache = {
    getQueryCache,
    invalidateQueries() {
      calls++;
      return Promise.resolve();
    },
  };
  refetch(live.events.mail.count, cache, key, now);
  wire.at(0).open();
  wire.raw("count", "bad");
  wire.raw("count", "bad");
  expect(time.errors.map((error) => error.code)).toEqual(["decode", "decode"]);
  live.pause();
  expect(time.clock.pending()).toBe(0);
  live.resume();
  wire.at(1).open();
  time.clock.advance(0);
  await settle();
  time.clock.advance(1000);
  expect(calls).toBe(1);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("pausing cancels timers and keeps in-flight demand for a new spread on return", async () => {
  const { clock, live, count, errors } = mailbox();
  const pending = Promise.withResolvers<void>();
  let calls = 0;
  refetch(
    count,
    {
      getQueryCache,
      invalidateQueries: () => (++calls === 1 ? pending.promise : Promise.resolve()),
    },
    key,
  );
  clock.advance(25);
  live.pause();
  expect(clock.pending()).toBe(0);
  clock.advance(40_000);
  pending.reject(new Error("Paused."));
  await settle();
  expect(errors).toEqual([]);
  live.resume();
  clock.advance(24);
  expect(calls).toBe(1);
  clock.advance(1);
  expect(calls).toBe(2);
  live.end();
});

test("the recipes refresh open pages, compare inbox revisions and apply event-only updates", async () => {
  const options = setup();
  const bus = local({ notice: Number, line: String });
  const live = createClient({ mail: bus.source }, options);
  const cache = queries();
  const inbox = ["inbox", "lee"];
  const recent = ["recent", "lee"];
  const page = ["orders", { page: 2, status: "open" }];
  const detail = [...inbox, "detail"];
  let calls = 0;
  cache.setQueryData(page, []);
  cache.setQueryData(detail, 1);
  cache.setQueryData(inbox, { revision: 12 });
  const stop = new QueryObserver(cache, {
    queryKey: inbox,
    queryFn: () => ({ revision: ++calls + 11 }),
  }).subscribe(() => {});
  watchOpenOrders(cache, live.events.mail.notice);
  watchInbox(cache, "lee", live.events.mail.notice);
  recentMessages(cache, "lee", live.events.mail.line);
  options.clock.advance(25);
  await settle();
  expect(cache.getQueryState(page)?.isInvalidated).toBeTrue();
  expect(cache.getQueryState(detail)?.isInvalidated).toBeFalse();
  bus.emit("notice", 12);
  for (const line of ["A", "B", "C", "D", "E", "F"]) bus.emit("line", line);
  options.clock.advance(25);
  expect(calls).toBe(1);
  expect(cache.getQueryData(recent)).toEqual(["F", "E", "D", "C", "B"]);
  bus.emit("notice", 13);
  options.clock.advance(25);
  await settle();
  expect(cache.getQueryData(inbox)).toEqual({ revision: 13 });
  live.end();
  bus.emit("line", "G");
  expect(cache.getQueryData(recent)).toEqual(["F", "E", "D", "C", "B"]);
  stop();
});

test("a paused query stays stale without retries until a fresh ready after network return", async () => {
  const { clock, count, live } = mailbox();
  const cache = queries();
  cache.setQueryData(key, 100);
  let calls = 0;
  const stop = new QueryObserver(cache, {
    queryKey: key,
    networkMode: "online",
    queryFn: () => ++calls,
  }).subscribe(() => {});
  const online = onlineManager.isOnline();
  try {
    onlineManager.setOnline(false);
    refetch(count, cache, key, now);
    clock.advance(0);
    await settle();
    expect(cache.getQueryState(key)?.fetchStatus).toBe("paused");
    expect(cache.getQueryState(key)?.isInvalidated).toBeTrue();
    expect(clock.pending()).toBe(0);
    expect(calls).toBe(0);
    live.pause();
    onlineManager.setOnline(true);
    live.resume();
    clock.advance(0);
    await settle();
    expect(calls).toBe(1);
    expect(cache.getQueryData(key)).toBe(1);
  } finally {
    stop();
    live.end();
    onlineManager.setOnline(online);
  }
});

for (const state of ["refused", "rollback"]) {
  test(`a wake respects ${state} during an armed batch`, () => {
    const time = setup();
    const wire = testSource({ notice: Number });
    let wake!: () => void;
    const live = createClient(
      { feed: wire.source },
      {
        ...time,
        lifecycle(controls) {
          wake = controls.wake;
          return () => {};
        },
      },
    );
    let calls = 0;
    const cache: Cache = {
      getQueryCache: () => ({ findAll: () => [] }),
      invalidateQueries() {
        calls++;
        return Promise.resolve();
      },
    };
    refetch(live.events.feed.notice, cache, key);
    wire.at(0).open();
    if (state === "refused") wire.at(0).fail("refused");
    else time.clock.jump(-3600000);
    wake();
    time.clock.advance(1000);
    expect(calls).toBe(state === "refused" ? 0 : 1);
    live.end();
  });
}
