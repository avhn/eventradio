import { expect, test } from "bun:test";
import type { Replay } from "eventradio/ordered";
import { setupFeed } from "./ordered-feed.js";

const seed = () => ({ at: 41, state: 100 });

test("each bounded page is checked, applied while stale and released before the next", async () => {
  for (const length of [50, 100]) {
    const feed = setupFeed({ seed });
    const { pages, state, send, changes, current, status, clock } = feed;
    const head = 641;
    send(head);
    send(head + 1);
    for (let at = 41; at < head; at += length) {
      const index = (at - 41) / length;
      const job = pages[index]!;
      expect(pages).toHaveLength(index + 1);
      expect(job).toMatchObject({
        after: at,
        head: index ? head : undefined,
        next: index ? String(at) : undefined,
      });
      expect(job.limits.count).toBe(index ? 253 : 256);
      expect(current).toEqual([]);
      const end = at + length;
      const items = Array.from({ length: length + 1 }, (_, i) => end - i);
      clock.advance(10);
      await job.send({ head, end, ...(end < head && { next: String(end) }), items });
      expect(state()?.at).toBe(end === head ? head + 1 : end);
      expect(status().freshness).toBe(end === head ? "current" : "stale");
    }
    expect(changes).toEqual(Array.from({ length: 601 }, (_, i) => 42 + i));
    expect(current).toEqual([642]);
    expect(feed.errors).toEqual([]);
    feed.end();
  }
});

test("a distant head cannot keep replay running without a report and backoff", async () => {
  const feed = setupFeed({ seed });
  const { pages, snapshots, clock, errors, current, status } = feed;
  const head = Number.MAX_SAFE_INTEGER;
  for (let i = 0; i < 256; i++) {
    const end = 42 + i;
    await pages[i]!.send({ head, end, next: "more", items: [end] });
  }
  expect(pages).toHaveLength(256);
  expect(status()).toMatchObject({ phase: "recovering", freshness: "stale" });
  expect(errors).toMatchObject([{ code: "recovery", event: "price" }]);
  expect(String(errors[0]?.cause)).toContain("replay");
  clock.advance(124);
  expect(snapshots).toHaveLength(0);
  clock.advance(1);
  expect(snapshots[0]).toMatchObject({
    after: 297,
    through: head,
    head: undefined,
    next: undefined,
    limits: pages[0]!.limits,
  });
  await snapshots[0]!.send(297);
  clock.advance(249);
  expect(snapshots).toHaveLength(1);
  expect(current).toEqual([]);
  clock.advance(1);
  await snapshots[1]!.send(head);
  expect(current).toEqual([head]);
  expect(pages).toHaveLength(256);
  feed.end();
});

test("a long history can finish on page 256 and drain new live events without delay", async () => {
  const feed = setupFeed({ seed, count: 129 });
  const { pages, clock, current, changes, snapshots } = feed;
  const head = 41 + 256 * 128;
  for (let i = 0; i < 256; i++) {
    const end = 41 + (i + 1) * 128;
    const items = Array.from({ length: 128 }, (_, j) => end - 127 + j);
    if (end === head) feed.send(head + 1);
    clock.advance(25);
    await pages[i]!.send({ head, end, items, ...(end < head && { next: String(end) }) });
  }
  expect(current).toEqual([head + 1]);
  expect(changes).toHaveLength(256 * 128 + 1);
  expect(clock.draws()).toBe(0);
  feed.send(head + 3);
  await pages[256]!.send({ head: head + 3, end: head + 3, items: [head + 2, head + 3] });
  expect(current).toEqual([head + 1, head + 3]);
  expect(snapshots).toHaveLength(0);
  expect(feed.errors).toEqual([]);
  feed.end();
});

test("new gaps during catch-up share the same page limit even without continuation tokens", async () => {
  const feed = setupFeed({ seed });
  for (let i = 0; i < 256; i++) {
    const head = 43 + 2 * i;
    feed.send(head + 2);
    await feed.pages[i]!.send({ head, end: head, items: [head - 1, head] });
  }
  expect(feed.pages).toHaveLength(256);
  expect(feed.current).toEqual([]);
  feed.clock.advance(125);
  expect(feed.snapshots[0]).toMatchObject({ after: 553, through: 555 });
  // A value listener can expose another gap before this snapshot becomes current.
  feed.price.value.subscribe(() => {
    if (feed.state()?.at === 554) feed.send(557);
  });
  await feed.snapshots[0]!.send(554);
  expect(feed.current).toEqual([]);
  expect(feed.pages).toHaveLength(256);
  feed.clock.advance(125);
  expect(feed.snapshots[1]).toMatchObject({ after: 555, through: 557 });
  await feed.snapshots[1]!.send(556);
  expect(feed.current).toEqual([557]);
  expect(feed.changes.at(-1)).toBe(557);
  feed.send(559);
  expect(feed.pages[256]).toMatchObject({ after: 557, through: 559 });
  feed.end();
});

test("a page that cannot fit beside live data stops before reading more items", async () => {
  for (const limits of [{ count: 2 }, { bytes: 2048 }]) {
    const feed = setupFeed({ seed, ...limits });
    feed.send(44);
    let reads = 0;
    const items = ["0".repeat(350) + "42", "43"];
    Object.defineProperty(items, limits.count ? 0 : 1, {
      get() {
        reads++;
        return "43";
      },
    });
    await feed.pages[0]!.send({ head: 43, end: 43, items });
    expect(reads).toBe(0);
    expect(feed.errors.map(({ code }) => code)).toEqual(["overflow"]);
    expect(feed.changes).toEqual([]);
    feed.end();
  }
});

test("a full byte budget or expired request stops replay before the next getter", async () => {
  for (const limit of ["bytes", "age"]) {
    const feed = setupFeed({ seed, bytes: limit === "bytes" ? 6 : 12, ageMs: 10 });
    const reads: number[] = [];
    const items = Object.defineProperties(["42", "43"], {
      0: {
        get() {
          reads.push(42);
          if (limit === "age") feed.clock.jump(10);
          return "42";
        },
      },
      1: {
        get() {
          reads.push(43);
          throw new Error("No capacity left.");
        },
      },
    });
    await feed.pages[0]!.send({ head: 43, end: 43, items });
    expect(reads).toEqual([42]);
    expect(feed.errors.map(({ code }) => code)).toEqual(["overflow"]);
    expect(feed.changes).toEqual([]);
    feed.end();
  }
});

test("a replay getter that ends the session stops inspection of its result", async () => {
  for (const field of ["head", "end", "item"]) {
    const feed = setupFeed({ seed });
    const probes: PropertyKey[] = [];
    function probe(_: object, key: PropertyKey) {
      probes.push(key);
      return false;
    }
    const reply = { head: 42, end: 42, items: [42] };
    const item = field === "item";
    Object.defineProperty(item ? reply.items : reply, item ? 0 : field, {
      get() {
        feed.client.end();
        return new Proxy({}, { get: probe, has: probe });
      },
    });
    await feed.pages[0]!.send(reply);
    expect(probes).toEqual([]);
    expect(feed.changes).toEqual([]);
    feed.end();
  }
});

test("a replay item cannot switch values between size checking and decoding", async () => {
  const feed = setupFeed({ seed, bytes: 6 });
  let reads = 0;
  const items = Object.defineProperty([""], 0, {
    get: () => (++reads === 1 ? "42" : "0".repeat(1000) + "42"),
  });
  await feed.pages[0]!.send({ head: 42, end: 42, items });
  expect(reads).toBe(1);
  expect(feed.changes).toEqual([42]);
  expect(feed.current).toEqual([42]);
  feed.end();
});

test("pausing while checking a reply cannot raise the next request's floor or inspect more items", async () => {
  for (const pause of ["head", "item"]) {
    const feed = setupFeed({ seed });
    const reads: number[] = [];
    const items = Object.defineProperties([42, 43], {
      0: {
        get() {
          reads.push(42);
          feed.client.pause();
          return 42;
        },
      },
      1: {
        get() {
          reads.push(43);
          return 43;
        },
      },
    });
    await feed.pages[0]!.send({
      get head() {
        if (pause === "head") feed.client.pause();
        return 43;
      },
      end: 43,
      items,
    });
    feed.client.resume();
    feed.wire.at(1).open();
    expect(feed.pages[1]?.through).toBe(pause === "head" ? 41 : 43);
    expect(reads).toEqual(pause === "head" ? [] : [42]);
    expect(feed.changes).toEqual([]);
    feed.end();
  }
});

test("a verified prefix frees capacity for input received later in the same page", async () => {
  const feed = setupFeed({ seed, count: 2, bytes: 2048 });
  feed.price.on((n) => {
    if (n === 43) feed.send(44);
  });
  await feed.pages[0]!.send({ head: 43, end: 43, items: [42, 43] });
  expect(feed.errors).toEqual([]);
  expect(feed.changes).toEqual([42, 43, 44]);
  expect(feed.current).toEqual([44]);
  feed.end();
});

test("a failed continuation retries the same cut, but a disconnect starts after the verified prefix", async () => {
  const feed = setupFeed({ seed });
  const { pages, clock, state, changes, peer, errors } = feed;
  await pages[0]!.send({ head: 44, end: 42, next: "two", items: [42] });
  const cause = new Error("Please retry.");
  await pages[1]!.fail(cause);
  expect(errors).toMatchObject([{ source: "market", event: "price", code: "recovery", cause }]);
  clock.advance(124);
  expect(pages).toHaveLength(2);
  clock.advance(1);
  expect(pages[2]).toMatchObject({ after: 42, head: 44, next: "two" });
  expect(peer.joins).toHaveLength(1);
  peer.down();
  expect(pages[2]!.signal.aborted).toBe(true);
  peer.open();
  expect(pages[3]).toMatchObject({ after: 42, head: undefined, next: undefined, through: 44 });
  await pages[2]!.send({ head: 44, end: 44, items: [43, 44] });
  expect(changes).toEqual([42]);
  await pages[3]!.send({ head: 45, end: 45, items: [43, 44, 45] });
  expect(changes).toEqual([42, 43, 44, 45]);
  expect(state()).toEqual({ at: 45, state: 274 });
  feed.end();
});

test("an invalid page cannot borrow live data to satisfy its own proof", async () => {
  const bad: Replay[] = [
    { head: 44, end: 44, items: [42, 44, 44] },
    { head: 44, end: 44, items: [42, 43] },
    { head: 44, end: 41, next: "again", items: [] },
    { head: 44, end: 42, items: [42] },
    { head: 44, end: 42, next: "", items: [42] },
    { head: 44, end: 44, next: "more", items: [42, 43, 44] },
    { head: 44, end: 44, items: [40, 42, 43, 44] },
    { head: 44, end: 42, next: "more", items: [42, 43] },
    { head: 42.5, end: 42, items: [42] },
    { head: 44, end: 44, items: [42, -1, 43, 44] },
    { head: Number.MAX_SAFE_INTEGER, end: Number.MAX_SAFE_INTEGER, items: [] },
  ];
  for (const reply of bad) {
    const feed = setupFeed({ seed });
    feed.send(43);
    await feed.pages[0]!.send(reply);
    expect(feed.changes).toEqual([]);
    expect(feed.snapshots).toHaveLength(1);
    expect(feed.current).toEqual([]);
    expect(feed.errors.map((e) => e.code)).toEqual(["recovery"]);
    feed.end();
  }
});

test("a moving head cannot advance the cursor or lower the required snapshot", async () => {
  const feed = setupFeed({ seed });
  await feed.pages[0]!.send({ head: 44, end: 42, next: "last", items: [42] });
  await feed.pages[1]!.send({ head: 43, end: 43, items: [43] });
  expect(feed.changes).toEqual([42]);
  expect(feed.snapshots[0]?.through).toBe(44);
  await feed.snapshots[0]!.send(43);
  expect(feed.state()?.at).toBe(42);
  expect(feed.current).toEqual([]);
  feed.clock.advance(125);
  await feed.snapshots[1]!.send(44);
  expect(feed.current).toEqual([44]);
  feed.end();
});

test("a stale snapshot needs a complete bridge and can never rewind the accepted pair", async () => {
  const feed = setupFeed({ snapshotsOnly: true });
  const { snapshots, send, state, current, changes, clock } = feed;
  send(42);
  send(44);
  await snapshots[0]!.send(41);
  expect(state()).toBeUndefined();
  expect(current).toEqual([]);
  send(43);
  clock.advance(125);
  await snapshots[1]!.send(41);
  expect(current).toEqual([44]);
  expect(changes).toEqual([42, 43, 44]);
  const latest = state();
  send(46);
  await snapshots[2]!.send(43);
  expect(state()).toBe(latest);
  expect(feed.status().freshness).toBe("stale");
  clock.advance(125);
  await snapshots[3]!.send(46);
  expect(changes).toEqual([42, 43, 44]);
  expect(state()).toEqual({ at: 46, state: 46 });
  feed.end();
});

test("an equal snapshot confirms the same pair without notifying value readers again", async () => {
  const feed = setupFeed({ seed, snapshotsOnly: true });
  const saved = feed.state();
  let updates = 0;
  feed.price.value.subscribe(() => updates++);
  await feed.snapshots[0]!.send(41);
  expect(feed.state()).toBe(saved);
  expect(updates).toBe(0);
  expect(feed.current).toEqual([41]);
  feed.end();
});

test("an empty history can prove a quiet rejoin but expiry replaces state without a change", async () => {
  const feed = setupFeed({ seed });
  const saved = feed.state();
  await feed.pages[0]!.send({ head: 41, end: 41, items: [] });
  expect(feed.state()).toBe(saved);
  feed.peer.down();
  feed.peer.open();
  expect(feed.status().freshness).toBe("stale");
  await feed.pages[1]!.send("expired");
  expect(feed.snapshots).toHaveLength(1);
  await feed.snapshots[0]!.send(43);
  expect(feed.current).toEqual([41, 43]);
  expect(feed.changes).toEqual([]);
  expect(feed.errors).toEqual([]);
  feed.end();
});

test("a refusal erases only this channel, stays latched and names the source and event", async () => {
  for (const seeded of [true, false]) {
    const feed = setupFeed(seeded ? { seed } : {});
    const { errors, state, status, snapshots, pages, other, peer, wire, clock } = feed;
    other.on(() => {});
    await (seeded ? pages : snapshots)[0]!.send("refused");
    expect(status().phase).toBe("refused");
    expect(state()).toBeUndefined();
    expect(errors).toMatchObject([{ code: "refused", source: "market", event: "price" }]);
    expect(errors[0]?.message).toContain("market.price");
    feed.listen();
    clock.advance(30000);
    wire.emit("other", 12);
    expect(other.value.getSnapshot()).toBe(12);
    expect(peer.joins).toHaveLength(2);
    feed.end();
  }
});

test("an invalid final page or a head below the request cannot reduce a prefix", async () => {
  const cases = [
    { reply: { head: 42, end: 43, items: [42, 43] } },
    { reply: { head: 42, end: 42, items: { 0: 42, length: 1 } as never } },
    { gap: true, reply: { head: 42, end: 42, items: [42] } },
  ];
  for (const { gap, reply } of cases) {
    const reduced: number[] = [];
    const feed = setupFeed({
      seed,
      apply(state, n) {
        reduced.push(n);
        return state + n;
      },
    });
    if (gap) {
      await feed.pages[0]!.send({ head: 41, end: 41, items: [] });
      feed.send(43);
      expect(feed.pages[1]?.through).toBe(43);
    }
    await feed.pages.at(-1)!.send(reply);
    expect(reduced).toEqual([]);
    expect(feed.changes).toEqual([]);
    expect(feed.status().freshness).toBe("stale");
    expect(feed.current).toEqual(gap ? [41] : []);
    expect(feed.snapshots).toHaveLength(1);
    expect(feed.errors.map((error) => error.code)).toEqual(["recovery"]);
    feed.end();
  }
});

test("a continuation token occupies bytes with its page and while awaiting the next one", async () => {
  for (const bytes of [1026, 1027]) {
    const feed = setupFeed({ seed, bytes });
    await feed.pages[0]!.send({ head: 43, end: 42, next: "a", items: [42] });
    if (bytes === 1026) {
      expect(feed.changes).toEqual([]);
      expect(feed.errors.map((error) => error.code)).toEqual(["overflow"]);
    } else {
      expect(feed.pages[1]?.limits.bytes).toBe(1024);
      await feed.pages[1]!.send({ head: 43, end: 43, items: [43] });
      expect(feed.changes).toEqual([42, 43]);
      expect(feed.errors).toEqual([]);
    }
    feed.end();
  }
});

test("retrying a continuation does not renew its deadline", async () => {
  const feed = setupFeed({ seed, ageMs: 200 });
  await feed.pages[0]!.send({ head: 43, end: 42, next: "a", items: [42] });
  await feed.pages[1]!.fail(new Error("No response."));
  feed.clock.advance(125);
  expect(feed.pages[2]?.next).toBe("a");
  feed.clock.advance(74);
  expect(feed.pages[2]?.signal.aborted).toBe(false);
  feed.clock.advance(1);
  expect(feed.pages[2]?.signal.aborted).toBe(true);
  expect(feed.errors.map((error) => error.code)).toEqual(["recovery", "overflow"]);
  feed.end();
});

test("retries back off on the same lease without charging the wake-up to the next request", async () => {
  for (const count of [1, 3]) {
    const feed = setupFeed({ seed, count, bytes: 1024 });
    await feed.pages[0]!.fail(new Error("No response."));
    feed.clock.advance(125);
    expect(feed.pages[1]?.limits).toEqual(feed.pages[0]!.limits);
    await feed.pages[1]!.fail(new Error("Still unavailable."));
    feed.clock.advance(249);
    expect(feed.pages).toHaveLength(2);
    feed.clock.advance(1);
    expect(feed.pages[2]?.limits).toEqual(feed.pages[0]!.limits);
    await feed.pages[2]!.send({ head: 42, end: 42, items: [42] });
    expect(feed.peer.leaves).toBe(0);
    expect(feed.changes).toEqual([42]);
    expect(feed.errors.map((error) => error.code)).toEqual(["recovery", "recovery"]);
    feed.end();
  }
});
