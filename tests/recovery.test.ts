import { expect, test } from "bun:test";
import { setupFeed } from "./ordered-feed.js";

const seed = () => ({ at: 41, state: 100 });

test("a full buffer or expanded event revokes the old proof and requires a post-loss snapshot", async () => {
  for (const options of [{ count: 2 }, { bytes: 2048 }, { bytes: 3000, measure: () => 1500 }]) {
    const feed = setupFeed({ seed, ...options });
    const { send, clock, snapshots, pages, errors, changes, state, status } = feed;
    send(43);
    send(44);
    expect(errors).toEqual([]);
    send(45);
    expect(pages[0]?.signal.aborted).toBe(true);
    expect(status()).toMatchObject({ phase: "waiting", freshness: "stale", losses: 1 });
    expect(errors.map((e) => e.code)).toEqual(["overflow"]);
    clock.advance(125);
    expect(pages).toHaveLength(1);
    expect(snapshots[0]?.after).toBe(41);
    await pages[0]!.send({ head: 42, end: 42, items: [42] });
    expect(changes).toEqual([]);
    expect(state()).toEqual(seed());
    await snapshots[0]!.send(46);
    expect(feed.current).toEqual([46]);
    feed.end();
  }
});

test("the decoded size also bounds a live successor, including input sent by its listener", async () => {
  for (const bytes of [0, 2049, 1025]) {
    const feed = setupFeed({ bytes: 2048, measure: () => bytes });
    await feed.snapshots[0]!.send(41);
    feed.price.on((n) => {
      if (n === 42) feed.send(43);
    });
    feed.send(42);
    expect(feed.changes).toEqual(bytes === 1025 ? [42] : []);
    expect(feed.errors.map((e) => e.code)).toEqual(["overflow"]);
    expect(feed.status().freshness).toBe("stale");
    feed.clock.advance(125);
    expect(feed.snapshots[1]?.through).toBe(42);
    feed.end();
  }
});

test("a refusal is terminal even when live data fills the buffer", async () => {
  for (const saved of [false, true]) {
    const feed = setupFeed({ count: 1, ...(saved && { seed }) });
    feed.send(42);
    await (saved ? feed.pages : feed.snapshots)[0]!.send("refused");
    expect(feed.status().phase).toBe("refused");
    expect(feed.errors.map((e) => e.code)).toEqual(["refused"]);
    expect(feed.state()).toBeUndefined();
    feed.clock.advance(5000);
    expect(feed.peer.joins).toHaveLength(1);
    feed.end();
  }
});

test("a gap cannot start a request with no room for its answer", async () => {
  for (const limits of [{ count: 1 }, { bytes: 1024 }]) {
    const feed = setupFeed(limits);
    await feed.snapshots[0]!.send(41);
    feed.send(43);
    expect(feed.pages).toHaveLength(0);
    expect(feed.errors.map((e) => e.code)).toEqual(["overflow"]);
    feed.clock.advance(125);
    expect(feed.snapshots[1]?.through).toBe(43);
    await feed.snapshots[1]!.send(43);
    expect(feed.current).toEqual([41, 43]);
    feed.end();
  }
});

test("a response shares its count and bytes with buffered live changes", async () => {
  for (const limits of [{ count: 2 }, { bytes: 3071 }, { bytes: 3600, measure: () => 1300 }]) {
    const feed = setupFeed({ seed, ...limits });
    feed.send(44);
    await feed.pages[0]!.send({ head: 43, end: 43, items: [42, 43] });
    expect(feed.changes).toEqual([]);
    expect(feed.errors.map((e) => e.code)).toEqual(["overflow"]);
    feed.end();
  }
  const feed = setupFeed({ seed, count: 3, bytes: 3072 });
  feed.send(44);
  await feed.pages[0]!.send({ head: 43, end: 43, items: [42, 43] });
  expect(feed.changes).toEqual([42, 43, 44]);
  expect(feed.errors).toEqual([]);
  feed.end();
});

test("a request expires at equality even with no input or when its timer is late", async () => {
  for (const late of [false, true]) {
    const feed = setupFeed({ ageMs: 10 });
    const first = feed.snapshots[0]!;
    if (late) feed.clock.jump(10);
    else feed.clock.advance(10);
    await first.send(41);
    expect(first.signal.aborted).toBe(true);
    expect(feed.state()).toBeUndefined();
    expect(feed.errors.map((error) => error.code)).toEqual(["overflow"]);
    feed.clock.advance(125);
    await feed.snapshots[1]!.send(42);
    expect(feed.current).toEqual([42]);
    feed.end();
  }
});

test("a clock correction can make the second buffered change expire first", async () => {
  for (const late of [true, false]) {
    const feed = setupFeed({ seed, ageMs: 10 });
    feed.send(44);
    feed.clock.jump(-5);
    feed.send(42);
    if (late) feed.clock.jump(10);
    else feed.clock.advance(10);
    await feed.pages[0]!.send({ head: 43, end: 43, items: [42, 43] });
    expect(feed.changes).toEqual([]);
    expect(feed.errors.map(({ code }) => code)).toEqual(["overflow"]);
    expect(feed.current).toEqual([]);
    feed.end();
  }
});

test("a buffered change keeps its original deadline through pagination and application", async () => {
  const feed = setupFeed({
    seed,
    ageMs: 10,
    apply(state, n) {
      if (n === 44) feed.clock.jump(4);
      return state + n;
    },
  });
  feed.send(44);
  feed.clock.advance(3);
  await feed.pages[0]!.send({ head: 43, end: 42, next: "tail", items: [42] });
  feed.clock.advance(3);
  await feed.pages[1]!.send({ head: 43, end: 43, items: [43] });
  expect(feed.changes).toEqual([42, 43]);
  expect(feed.errors.map((error) => error.code)).toEqual(["overflow"]);
  expect(feed.current).toEqual([]);
  feed.end();
});

test("queued live data cannot let a replay prefix appear current", async () => {
  const feed = setupFeed({ seed });
  feed.price.on((n) => {
    if (n === 42) feed.send(45);
  });
  await feed.pages[0]!.send({ head: 43, end: 43, items: [42, 43] });
  expect(feed.changes).toEqual([42, 43]);
  expect(feed.current).toEqual([]);
  expect(feed.pages[1]).toMatchObject({ after: 43, through: 45 });
  await feed.pages[1]!.send({ head: 45, end: 45, items: [44, 45] });
  expect(feed.current).toEqual([45]);
  expect(feed.changes).toEqual([42, 43, 44, 45]);
  feed.end();
});

test("a live suffix listener can reveal another gap before recovery publishes current", async () => {
  const feed = setupFeed({ seed });
  feed.send(43);
  feed.price.on((n) => {
    if (n === 43) feed.send(45);
  });
  await feed.pages[0]!.send({ head: 42, end: 42, items: [42] });
  expect(feed.current).toEqual([]);
  expect(feed.pages[1]).toMatchObject({ after: 43, through: 45 });
  await feed.pages[1]!.send({ head: 45, end: 45, items: [44, 45] });
  expect(feed.changes).toEqual([42, 43, 44, 45]);
  expect(feed.current).toEqual([45]);
  feed.end();
});

test("a pause during replay keeps exactly the committed prefix for the next request", async () => {
  const feed = setupFeed({ seed });
  feed.price.on((n) => {
    if (n === 42) feed.client.pause();
  });
  await feed.pages[0]!.send({ head: 43, end: 43, items: [42, 43] });
  expect(feed.changes).toEqual([42]);
  expect(feed.status().freshness).toBe("stale");
  feed.client.resume();
  feed.wire.at(1).open();
  expect(feed.pages[1]?.after).toBe(42);
  await feed.pages[1]!.send({ head: 43, end: 43, items: [43] });
  expect(feed.changes).toEqual([42, 43]);
  expect(feed.current).toEqual([43]);
  feed.end();
});

test("the last stop aborts work, a remount reuses the join, a release retains only the floor", async () => {
  let reads = 0;
  const feed = setupFeed({
    seed: () => {
      reads++;
      return seed();
    },
  });
  feed.stop();
  expect(feed.pages[0]!.signal.aborted).toBe(true);
  expect(feed.status().losses).toBe(1);
  feed.send(42);
  expect(feed.status().losses).toBe(1);
  feed.clock.advance(50);
  const stop = feed.listen();
  expect(feed.peer.joins).toHaveLength(1);
  await feed.pages[1]!.send({ head: 42, end: 42, items: [42] });
  stop();
  feed.clock.advance(100);
  expect(feed.state()).toBeUndefined();
  feed.listen();
  feed.wire.at(1).open();
  expect(feed.snapshots[0]?.after).toBe(42);
  expect(reads).toBe(1);
  await feed.snapshots[0]!.send(41);
  expect(feed.state()).toBeUndefined();
  feed.clock.advance(125);
  await feed.snapshots[1]!.send(42);
  expect(feed.state()?.at).toBe(42);
  expect(feed.changes).toEqual([42]);
  feed.end();
});

test("reading or applying invalid data keeps the old pair until a fresh snapshot", async () => {
  const cause = new Error("Bad change.");
  for (const options of [
    {
      read: () => {
        throw cause;
      },
    },
    {
      apply: () => {
        throw cause;
      },
    },
  ]) {
    const feed = setupFeed(options);
    await feed.snapshots[0]!.send(41);
    const saved = feed.state();
    feed.send(42);
    expect(feed.state()).toBe(saved);
    expect(feed.changes).toEqual([]);
    expect(feed.errors[0]?.cause).toBe(cause);
    expect(feed.status().freshness).toBe("stale");
    feed.clock.advance(125);
    await feed.snapshots[1]!.send(43);
    expect(feed.pages).toHaveLength(0);
    expect(feed.current).toEqual([41, 43]);
    feed.end();
  }
});

test("the raw snapshot and live buffer share one byte limit", async () => {
  for (const bytes of [2047, 2048]) {
    const feed = setupFeed({ bytes });
    feed.send(42);
    await feed.snapshots[0]!.send(41);
    expect(feed.changes).toEqual(bytes === 2047 ? [] : [42]);
    expect(feed.errors.map((error) => error.code)).toEqual(bytes === 2047 ? ["overflow"] : []);
    feed.end();
  }
});

test("unsafe epochs and negative dense positions fail even before a baseline exists", () => {
  for (const position of [{ epoch: 2 ** 53, seq: 1 }, -1]) {
    const feed = setupFeed({ position: () => position });
    feed.send(1);
    expect(feed.snapshots[0]?.signal.aborted).toBe(true);
    expect(feed.changes).toEqual([]);
    expect(feed.state()).toBeUndefined();
    expect(feed.errors.map((error) => error.code)).toEqual(["decode"]);
    feed.end();
  }
});

test("an invalid saved position or state cannot initialize a request", () => {
  for (const invalid of [
    { at: -1, state: 100 },
    { at: 41, state: undefined as never },
  ]) {
    const feed = setupFeed({ seed: () => invalid });
    expect(feed.state()).toBeUndefined();
    expect(feed.pages).toHaveLength(0);
    expect(feed.snapshots).toHaveLength(0);
    expect(feed.errors.map((error) => error.code)).toEqual(["decode"]);
    feed.end();
  }
});

test("a promise or missing reducer result never advances the pair", async () => {
  for (const result of [Promise.resolve(125), undefined]) {
    const feed = setupFeed({ apply: () => result as never });
    await feed.snapshots[0]!.send(41);
    const pair = feed.state();
    feed.send(42);
    expect(feed.state()).toBe(pair);
    expect(feed.changes).toEqual([]);
    expect(feed.errors.map((error) => error.code)).toEqual(["recovery"]);
    feed.end();
  }
});

test("a held change expires even when its page has settled and no more events arrive", async () => {
  const feed = setupFeed({ seed });
  await feed.pages[0]!.send({ head: 41, end: 41, items: [] });
  feed.send(43);
  feed.clock.advance(4000);
  await feed.pages[1]!.send({ head: 43, end: 42, next: "tail", items: [42] });
  expect(feed.changes).toEqual([42]);
  feed.clock.advance(1000);
  expect(feed.pages[2]!.signal.aborted).toBe(true);
  expect(feed.errors.map((e) => e.code)).toEqual(["overflow"]);
  feed.clock.advance(125);
  expect(feed.snapshots[0]?.after).toBe(42);
  await feed.pages[2]!.send({ head: 43, end: 43, items: [43] });
  expect(feed.changes).toEqual([42]);
  feed.end();
});
