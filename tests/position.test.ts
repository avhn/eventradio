import { expect, spyOn, test } from "bun:test";
import { createClient } from "eventradio";
import { ordered, type Position, type Recovery, type Replay } from "eventradio/ordered";
import { testSource } from "eventradio/testing";
import { Chain } from "../src/position.js";
import { setup } from "./helper.js";

function at(seq: number, epoch = 0) {
  return { epoch, seq };
}

function event(n: number, previous: number, epoch = 0) {
  return { at: at(n, epoch), previous: at(previous, epoch) };
}

function linked(start = 41, count = 256) {
  const time = setup();
  const snapshots: Recovery[] = [];
  const pages: Recovery[] = [];
  const changes: Position[] = [];
  let reply!: (page: Replay) => void;
  let restore!: (seq: Position) => void;
  const wire = testSource({
    update: ordered({
      mode: "linked",
      decode: (raw) => raw as ReturnType<typeof event>,
      position: (item) => item.at,
      previous: (item) => item.previous,
      seed: () => ({ at: start, state: 0 }),
      limits: { count, bytes: 262144, ageMs: 5000 },
      snapshot(request) {
        snapshots.push(request);
        return new Promise<Position>((resolve) => {
          restore = resolve;
        });
      },
      readSnapshot: (raw) => ({ at: raw as Position, state: 10 }),
      apply: (count) => count + 1,
      replay(request) {
        pages.push(request);
        return new Promise<Replay>((resolve) => {
          reply = resolve;
        });
      },
    }),
  });
  const client = createClient({ feed: wire.source }, time);
  const channel = client.events.feed.update;
  channel.on((item) => changes.push(item.at));
  wire.at(0).open();
  return {
    ...time,
    pages,
    snapshots,
    changes,
    channel,
    status: channel.status.getSnapshot,
    state: channel.value.getSnapshot,
    send: (item: ReturnType<typeof event>) => wire.emit("update", item),
    reconnect() {
      client.pause();
      client.resume();
      wire.at(wire.starts - 1).open();
    },
    reply: (page: Replay) => reply(page),
    restore: (seq: Position) => restore(seq),
    end() {
      client.end();
      expect(time.clock.pending()).toBe(0);
    },
  };
}

test("a linked stream follows predecessor edges rather than filling a numeric range", async () => {
  const feed = linked();
  feed.reply({ head: at(41), end: 41, items: [] });
  await Promise.resolve();
  feed.send(event(47, 41));
  feed.send(event(47, 41));
  expect(feed.changes).toEqual([at(47)]);
  expect(feed.status().freshness).toBe("current");
  const head = Number.MAX_SAFE_INTEGER;
  feed.send(event(head, 60));
  expect(feed.pages).toHaveLength(2);
  feed.reply({ head, end: head, items: [event(head, 60), event(60, 47)] });
  await Promise.resolve();
  expect(feed.changes).toEqual([at(47), at(60), at(head)]);
  expect(feed.state()).toEqual({ at: at(head), state: 3 });
  expect(feed.errors).toEqual([]);
  feed.end();
});

test("forks, cycles, crossing links and invalid numbers break coverage", () => {
  for (const item of [
    event(51, 47),
    event(50, 48),
    event(49, 46),
    event(51, 49),
    event(49, 49),
    event(49, 50),
    event(46, 40),
    event(0.5, 0),
    event(-1, 0),
    event(2 ** 53, 50),
    event(49, 47, -1),
    { at: at(50, 1), previous: at(41) },
  ]) {
    const feed = linked();
    feed.send(event(50, 47));
    feed.send(item);
    expect(feed.pages[0]!.signal.aborted).toBe(true);
    expect(feed.changes).toEqual([]);
    expect(feed.status().freshness).toBe("stale");
    expect(feed.errors.map((error) => error.code)).toEqual(["decode"]);
    feed.clock.advance(125);
    expect(feed.snapshots).toHaveLength(1);
    feed.end();
  }
});

test("a linked page cannot cross a live change or hide a fork at a repeated position", async () => {
  for (const items of [
    [event(50, 41)],
    [event(46, 41), event(47, 46), event(50, 47)],
    [event(47, 41), event(48, 47), event(49, 47), event(50, 49)],
  ]) {
    const feed = linked();
    feed.send(event(47, 41));
    feed.reply({ head: 50, end: 50, items });
    await Promise.resolve();
    expect(feed.changes).toEqual([]);
    expect(feed.snapshots).toHaveLength(1);
    expect(feed.errors[0]?.code).toBe("recovery");
    feed.end();
  }
});

test("a later page cannot skip a known position just because the connection broke", async () => {
  const feed = linked();
  feed.send(event(47, 45));
  feed.reconnect();
  expect(feed.pages[1]?.through).toEqual(at(47));
  feed.reply({ head: 50, end: 45, next: "tail", items: [event(45, 41)] });
  await Promise.resolve();
  feed.reply({ head: 50, end: 50, items: [event(50, 45)] });
  await Promise.resolve();
  expect(feed.changes).toEqual([at(45)]);
  expect(feed.status().freshness).toBe("stale");
  expect(feed.snapshots[0]?.through).toBe(50);
  expect(feed.errors[0]?.code).toBe("recovery");
  feed.end();
});

test("a malformed page length cannot disable the pending count limit", async () => {
  const feed = linked();
  feed.reply({ head: 41, end: 41, items: new Proxy([], { get: () => NaN }) });
  await Promise.resolve();
  expect(feed.status().freshness).toBe("stale");
  expect(feed.errors.map(({ code }) => code)).toEqual(["recovery"]);
  feed.end();
});

test("reconnecting cannot let a page skip a known predecessor or an earlier live link", async () => {
  for (const missing of [45, 47]) {
    const feed = linked();
    feed.send(event(47, 45));
    feed.send(event(55, 50));
    feed.reconnect();
    const prefix = missing === 45 ? [event(47, 41), event(50, 47)] : [event(45, 41), event(50, 45)];
    feed.reply({ head: 55, end: 55, items: [...prefix, event(55, 50)] });
    await Promise.resolve();
    expect(feed.status().freshness).toBe("stale");
    expect(feed.changes).toEqual([]);
    expect(feed.snapshots[0]?.through).toEqual(at(55));
    expect(feed.errors.map(({ code }) => code)).toEqual(["recovery"]);
    feed.end();
  }
});

for (const step of [1, 3]) {
  test(`links of length ${step} do not rescan retained or earlier page items on each change`, () => {
    const past = new Map<number, number>();
    for (let i = 128; i > 0; i -= 2) past.set(i * step, (i - 1) * step);
    const scan = spyOn(past, Symbol.iterator);
    const keys = spyOn(past, "keys");
    const chain = new Chain<number>(128 * step, past);
    // A reset can empty the live chain before a shorter sequence starts.
    const old = { at: 1000, before: 900, event: 1000, bytes: 1, until: 10 };
    chain.add(old);
    chain.remove(old);
    const buffered = spyOn(chain.changes, "values");
    for (let i = 1; i <= 128; i++) {
      const at = i * step;
      const item = { at, before: at - step, event: at, bytes: 1, until: 10 };
      expect(chain.overlaps(item)).toBe(false);
      chain.add(item);
    }
    expect(buffered).not.toHaveBeenCalled();
    expect(scan.mock.calls.length + keys.mock.calls.length).toBeLessThan(2);
    buffered.mockRestore();
    scan.mockRestore();
    keys.mockRestore();
  });
}

test("a reconnect during a verified page preserves the remaining positions, not their payloads", async () => {
  const feed = linked();
  feed.channel.on(({ at }) => {
    if (at.seq === 43) feed.reconnect();
  });
  feed.reply({ head: 50, end: 50, items: [event(43, 41), event(47, 43), event(50, 47)] });
  await Promise.resolve();
  feed.clock.advance(0);
  expect(feed.pages[1]?.after).toEqual(at(43));
  feed.reply({ head: 50, end: 50, items: [event(50, 43)] });
  await Promise.resolve();
  expect(feed.status().freshness).toBe("stale");
  expect(feed.changes).toEqual([at(43)]);
  expect(feed.errors.map(({ code }) => code)).toEqual(["recovery"]);
  feed.end();
});

test("matching links can still be replayed after a disconnect and a reset forgets old links", async () => {
  const feed = linked();
  feed.send(event(47, 45));
  feed.reconnect();
  feed.reply({ head: 47, end: 47, items: [event(45, 41), event(47, 45)] });
  await Promise.resolve();
  expect(feed.status().freshness).toBe("current");
  feed.send(event(55, 50));
  feed.reconnect();
  feed.send(event(56, 49, 1));
  feed.restore(at(49, 1));
  await Promise.resolve();
  expect(feed.status().freshness).toBe("current");
  expect(feed.changes).toEqual([at(45), at(47), at(56, 1)]);
  expect(feed.errors).toEqual([]);
  feed.end();
});

test("too many interrupted links require a snapshot covering the discarded links", async () => {
  const feed = linked(41, 2);
  for (const n of [47, 55, 65]) {
    feed.send(event(n, n - 2));
    feed.reconnect();
  }
  expect(feed.snapshots[0]?.through).toEqual(at(65));
  feed.send(event(65, 63));
  feed.restore(63);
  await Promise.resolve();
  expect(feed.status().freshness).toBe("stale");
  expect(feed.changes).toEqual([]);
  feed.clock.advance(125);
  feed.restore(65);
  await Promise.resolve();
  expect(feed.status().freshness).toBe("current");
  feed.end();
});

test("an epoch change first seen in history drops the old live links", async () => {
  const feed = linked();
  feed.send(event(47, 41));
  feed.reply({ head: at(46, 1), end: at(46, 1), items: [] });
  await Promise.resolve();
  expect(feed.snapshots[0]?.through).toEqual(at(46, 1));
  feed.send(event(47, 46, 1));
  feed.restore(at(46, 1));
  await Promise.resolve();
  expect(feed.changes).toEqual([at(47, 1)]);
  expect(feed.status().freshness).toBe("current");
  feed.end();
});

test("a live bridge to a new epoch must include the head reported by history", async () => {
  for (const crossing of [true, false]) {
    const feed = linked();
    feed.reply({ head: at(47, 1), end: at(47, 1), items: [] });
    await Promise.resolve();
    expect(feed.snapshots[0]?.through).toEqual(at(47, 1));
    if (!crossing) feed.send(event(47, 43, 1));
    feed.send(event(50, crossing ? 43 : 47, 1));
    feed.restore(at(43, 1));
    await Promise.resolve();
    expect(feed.status().freshness).toBe(crossing ? "stale" : "current");
    expect(feed.changes).toEqual(crossing ? [] : [at(47, 1), at(50, 1)]);
    feed.end();
  }
});

test("a conflicting live link cannot skip the rejected history head on retry", async () => {
  const feed = linked();
  feed.send(event(50, 41));
  feed.reply({ head: 47, end: 47, items: [event(47, 41)] });
  await Promise.resolve();
  expect(feed.errors.map(({ code }) => code)).toEqual(["recovery"]);
  feed.clock.advance(125);
  feed.send(event(50, 41));
  feed.restore(41);
  await Promise.resolve();
  expect(feed.status().freshness).toBe("stale");
  expect(feed.changes).toEqual([]);
  feed.clock.advance(125);
  feed.restore(50);
  await Promise.resolve();
  expect(feed.status().freshness).toBe("current");
  expect(feed.changes).toEqual([]);
  feed.end();
});

test("a higher epoch cancels the previous cut, ignores old traffic and needs its own snapshot", async () => {
  const feed = linked();
  feed.send(event(55, 50));
  feed.send(event(2, 1, 1));
  expect(feed.pages[0]!.signal.aborted).toBe(true);
  expect(feed.snapshots[0]?.through).toEqual(at(2, 1));
  feed.reply({ head: 55, end: 55, items: [event(50, 41), event(55, 50)] });
  feed.send(event(70, 55));
  await Promise.resolve();
  expect(feed.changes).toEqual([]);
  feed.restore(70);
  await Promise.resolve();
  expect(feed.state()?.at).toBe(41);
  expect(feed.status().freshness).toBe("stale");
  feed.clock.advance(125);
  feed.restore(at(1, 1));
  await Promise.resolve();
  feed.send(event(72, 70));
  feed.send(event(7, 2, 1));
  expect(feed.changes).toEqual([at(2, 1), at(7, 1)]);
  expect(feed.state()).toEqual({ at: at(7, 1), state: 12 });
  expect(feed.status().freshness).toBe("current");
  feed.end();
});

test("a buffered link cannot skip a head learned before or after it arrived", async () => {
  for (const when of ["before", "during", "expired"]) {
    const feed = linked();
    const crossing = event(50, 43);
    if (when === "before") feed.send(crossing);
    feed.reply({ head: 47, end: 43, next: "tail", items: [event(43, 41)] });
    await Promise.resolve();
    if (when !== "before") {
      expect(feed.pages[1]?.head).toBe(47);
      // A higher live requirement must not obscure the pinned head.
      feed.send(event(55, 50));
      if (when === "during") feed.send(crossing);
      feed.reply("expired");
      await Promise.resolve();
      if (when === "expired") feed.send(crossing);
    }
    expect(feed.errors).toHaveLength(1);
    expect(feed.status().freshness).toBe("stale");
    feed.clock.advance(125);
    expect(feed.snapshots.at(-1)?.through).toEqual(at(when === "before" ? 50 : 55));
    feed.restore(43);
    await Promise.resolve();
    expect(feed.changes).toEqual(when === "before" ? [] : [at(43)]);
    expect(feed.status().freshness).toBe("stale");
    feed.end();
  }
});

test("a repeated page boundary must agree with the last accepted link and every copy", async () => {
  for (const source of ["seed", "live", "page"]) {
    for (const conflict of [false, true]) {
      const feed = linked(source === "seed" ? 45 : 41);
      const boundary = event(45, 41);
      if (source === "page") {
        feed.reply({ head: 50, end: 45, next: "tail", items: [boundary] });
        await Promise.resolve();
      } else if (source === "live") {
        feed.reply({ head: 41, end: 41, items: [] });
        await Promise.resolve();
        feed.send(boundary);
        feed.send(event(50, 47));
      }
      const prefix = feed.changes.slice();
      const copies = source === "live" ? [] : [boundary];
      feed.reply({
        head: 50,
        end: 50,
        items: [event(47, 45), ...copies, event(45, conflict ? 43 : 41), event(50, 47)],
      });
      await Promise.resolve();
      expect(feed.changes).toEqual(conflict ? prefix : [...prefix, at(47), at(50)]);
      expect(feed.status().freshness).toBe(conflict ? "stale" : "current");
      expect(feed.errors.map((error) => error.code)).toEqual(conflict ? ["recovery"] : []);
      expect(feed.snapshots).toHaveLength(conflict ? 1 : 0);
      feed.end();
    }
  }
});

test("a superseded refusal and old traffic cannot take capacity from the new epoch", async () => {
  const feed = linked(41, 2);
  feed.send(event(2, 1, 1));
  expect(feed.pages[0]?.signal.aborted).toBe(true);
  feed.reply("refused");
  await Promise.resolve();
  expect(feed.status().phase).toBe("recovering");
  for (let seq = 42; seq < 48; seq++) feed.send(event(seq, seq - 1));
  expect(feed.errors).toEqual([]);
  feed.restore(at(1, 1));
  await Promise.resolve();
  expect(feed.changes).toEqual([at(2, 1)]);
  expect(feed.status().freshness).toBe("current");
  feed.end();
});

test("matching numbers cannot bridge a snapshot from the previous epoch", async () => {
  const feed = linked(0);
  feed.send(event(1, 0, 1));
  feed.restore(0);
  await Promise.resolve();
  expect(feed.changes).toEqual([]);
  expect(feed.status().freshness).toBe("stale");
  expect(feed.errors.map((error) => error.code)).toEqual(["recovery"]);
  feed.clock.advance(125);
  feed.restore(at(0, 1));
  await Promise.resolve();
  expect(feed.changes).toEqual([at(1, 1)]);
  expect(feed.status().freshness).toBe("current");
  feed.end();
});

test("a live copy of the accepted boundary cannot change its predecessor", async () => {
  const feed = linked();
  feed.reply({ head: 45, end: 45, items: [event(45, 41)] });
  await Promise.resolve();
  feed.send(event(45, 42));
  expect(feed.status().freshness).toBe("stale");
  expect(feed.changes).toEqual([at(45)]);
  expect(feed.errors.map((error) => error.code)).toEqual(["decode"]);
  feed.end();
});
