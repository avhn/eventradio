import { expect, test } from "bun:test";
import { createClient, latest, type Stop } from "eventradio";
import { local } from "eventradio/local";
import { ordered } from "eventradio/ordered";
import { push } from "eventradio/push";
import { refetch } from "eventradio/query";
import { fromStore } from "eventradio/store";
import { fakeClock, testSource } from "eventradio/testing";
import { setup } from "./helper.js";

for (const decision of ["attempt", "open", "join", "joined"] as const) {
  test(`pausing at ${decision} stops acquisition until resume`, () => {
    const clock = fakeClock();
    const feed = testSource({ n: Number });
    const client = createClient(
      { feed: feed.source },
      {
        clock,
        trace({ code }) {
          if (code === decision) client.pause();
        },
      },
    );
    const { n } = client.events.feed;
    n.on(() => {});
    if (feed.starts) feed.at(0).open();
    expect(client.status.feed.getSnapshot().phase).toBe("paused");
    expect(n.status.getSnapshot().phase).toBe("waiting");
    expect(clock.pending()).toBe(0);
    client.end();
  });
}

test("a packet arriving inside joined uses the new writer", () => {
  const time = setup();
  const feed = testSource({ n: Number });
  const seen: number[] = [];
  const client = createClient(
    { feed: feed.source },
    {
      ...time,
      trace({ code }) {
        if (code === "joined") feed.at(0).joins[0]!.receive(1);
      },
    },
  );
  client.events.feed.n.on((n) => seen.push(n));
  feed.at(0).open();
  feed.emit("n", 2);
  expect(seen).toEqual([1, 2]);
  expect(time.errors).toEqual([]);
  client.end();
});

test("accept sees a complete publication and cannot add readers to it", () => {
  const feed = local({ n: latest(Number, (n) => n > 0) });
  const seen: unknown[] = [];
  const late: string[] = [];
  const client = createClient(
    { feed: feed.source },
    {
      clock: fakeClock(),
      trace({ code }) {
        if (code !== "accept") return;
        seen.push([n.value.getSnapshot(), n.status.getSnapshot().freshness]);
        if (seen.length === 1) {
          n.on((value) => late.push(String(value)));
          n.value.subscribe(() => late.push("value"));
          n.status.subscribe(() => late.push("status"));
        }
      },
    },
  );
  const { n } = client.events.feed;
  n.on(() => {});
  feed.emit("n", 1);
  feed.emit("n", -1);
  client.end();
  expect(seen).toEqual([
    [1, "current"],
    [-1, "stale"],
  ]);
  expect(late).toEqual(["-1", "value", "status"]);
});

for (const action of ["pause", "down", "refuse"] as const) {
  test(`a ${action} inside accept revokes proof before another interval`, async () => {
    const time = setup();
    let requests = 0;
    const feed = testSource(
      {
        n: ordered({
          mode: "dense",
          decode: Number,
          position: (n) => n,
          snapshot: () => Promise.resolve(requests++),
          readSnapshot: (raw) => ({ at: Number(raw), state: Number(raw) }),
          apply: (state) => state + 1,
        }),
      },
      { owner: "borrowed" },
    );
    const client = createClient(
      { feed: feed.source },
      {
        ...time,
        trace({ code }) {
          if (code !== "accept") return;
          if (action === "pause") client.pause();
          else if (action === "down") feed.at(0).down();
          else feed.at(0).joins[0]!.refuse();
        },
      },
    );
    const { n } = client.events.feed;
    n.on(() => {});
    feed.at(0).open();
    await Promise.resolve();
    feed.emit("n", 1);
    if (action === "refuse") {
      expect(n.status.getSnapshot()).toMatchObject({ phase: "refused", freshness: "unknown" });
      expect(n.value.getSnapshot()).toBeUndefined();
    } else {
      expect(n.status.getSnapshot()).toMatchObject({ phase: "waiting", freshness: "stale" });
      client.resume();
      feed.at(feed.starts - 1).open();
      expect(n.status.getSnapshot().freshness).toBe("stale");
      expect(requests).toBe(2);
      await Promise.resolve();
      expect(n.status.getSnapshot().freshness).toBe("current");
    }
    client.end();
    expect(time.clock.pending()).toBe(0);
  });
}

for (const decision of ["down", "retry", "leave", "loss"] as const) {
  test(`${decision} observes all sibling leases retired and the first failure consumed`, () => {
    const time = setup();
    const feed = testSource({ a: Number, b: Number });
    const seen: number[] = [];
    let fired = false;
    const client = createClient(
      { feed: feed.source },
      {
        ...time,
        trace({ code }) {
          if (code !== decision || fired) return;
          fired = true;
          peer.joins[1]!.receive(42);
          peer.fail("refused");
        },
      },
    );
    client.events.feed.a.on(() => {});
    client.events.feed.b.on((n) => seen.push(n));
    const peer = feed.at(0);
    peer.open();
    peer.fail("retry");
    time.clock.advance(125);
    expect(fired).toBe(true);
    expect(seen).toEqual([]);
    expect(time.errors.map((p) => p.code)).toEqual(["transport"]);
    expect(feed.starts).toBe(2);
    client.end();
  });
}

test("down cannot revive a permanently refused source", () => {
  const time = setup();
  const feed = testSource({ n: Number });
  const seen: number[] = [];
  let first = true;
  const client = createClient(
    { feed: feed.source },
    {
      ...time,
      trace({ code }) {
        if (code === "down" && first) {
          first = false;
          peer.joins[0]!.receive(42);
          peer.fail("retry");
        }
      },
    },
  );
  client.events.feed.n.on((n) => seen.push(n));
  const peer = feed.at(0);
  peer.open();
  peer.fail("refused");
  expect(client.status.feed.getSnapshot().phase).toBe("refused");
  expect(seen).toEqual([]);
  expect(time.errors.map((p) => p.code)).toEqual(["refused"]);
  client.end();
});

for (const problem of ["decode", "listener", "overflow", "refused"] as const) {
  test(`ending while tracing ${problem} suppresses even the captured reporter`, () => {
    const time = setup();
    const feed = testSource({ n: Number });
    const client = createClient(
      { feed: feed.source },
      {
        ...time,
        trace({ code }) {
          if (code === (problem === "decode" || problem === "listener" ? "error" : problem))
            client.end();
        },
      },
    );
    client.events.feed.n.on(
      () => {
        throw new Error("Listener stopped.");
      },
      { onError: time.onError },
    );
    feed.at(0).open();
    if (problem === "listener") feed.emit("n", 1);
    else feed.at(0).fail(problem);
    expect(client.signal.aborted).toBe(true);
    expect(time.errors).toEqual([]);
    expect(time.clock.pending()).toBe(0);
  });
}

test("ending inside refresh releases the key without starting an invalidation", async () => {
  const clock = fakeClock();
  const calls: string[] = [];
  let login = "first";
  const cache = {
    getQueryCache: () => ({ findAll: () => [] }),
    invalidateQueries() {
      calls.push(login);
      return Promise.resolve();
    },
  };
  for (const name of ["first", "second"]) {
    login = name;
    const feed = local({ n: Number });
    const client = createClient(
      { feed: feed.source },
      {
        clock,
        trace({ code }) {
          if (code === "refresh" && name === "first") client.end();
        },
      },
    );
    refetch(client.events.feed.n, cache, ["balance"]);
    clock.advance(25);
    await Promise.resolve();
    client.end();
  }
  expect(calls).toEqual(["second"]);
  expect(clock.pending()).toBe(0);
});

test("a new revision inside duplicate prevents obsolete store proof", () => {
  let value = 1;
  let notify!: Stop;
  const feed = fromStore(
    {
      getSnapshot: () => value,
      subscribe(fn) {
        notify = fn;
        return () => {};
      },
    },
    { current: () => true },
  );
  const client = createClient(
    { feed },
    {
      clock: fakeClock(),
      trace({ code }) {
        if (code === "duplicate") {
          value = 2;
          notify();
        }
      },
    },
  );
  const { update } = client.events.feed;
  const stale: unknown[] = [];
  update.status.subscribe(() => {
    if (update.status.getSnapshot().freshness === "current" && update.value.getSnapshot() !== value)
      stale.push(update.value.getSnapshot());
  });
  update.on(() => {});
  notify();
  expect(update.value.getSnapshot()).toBe(2);
  expect(stale).toEqual([]);
  client.end();
});

test("pausing at hint cannot consume an id without publishing it", () => {
  let send!: (value: unknown) => void;
  const feed = push(
    (fn) => {
      send = fn;
      return () => {};
    },
    { audience: "a" },
  );
  const client = createClient(
    { feed },
    {
      clock: fakeClock(),
      trace({ code }) {
        if (code === "hint") client.pause();
      },
    },
  );
  const seen: string[] = [];
  client.events.feed.hint.on(({ id }) => seen.push(id));
  send({ audience: "a", id: "D7" });
  client.resume();
  send({ audience: "a", id: "D7" });
  expect(seen).toEqual(["D7"]);
  client.end();
});

test("ordered input at joined waits for the first proof", async () => {
  const time = setup();
  const feed = testSource({
    n: ordered({
      mode: "dense",
      decode: Number,
      position: (n) => n,
      snapshot: () => Promise.resolve(0),
      readSnapshot: (raw) => ({ at: Number(raw), state: Number(raw) }),
      apply: (state) => state + 1,
    }),
  });
  const client = createClient(
    { feed: feed.source },
    {
      ...time,
      trace({ code }) {
        if (code === "joined") feed.at(0).joins[0]!.receive(1);
      },
    },
  );
  const seen: number[] = [];
  client.events.feed.n.on((n) => seen.push(n));
  feed.at(0).open();
  await Promise.resolve();
  expect(seen).toEqual([1]);
  expect(time.errors).toEqual([]);
  client.end();
});

test("the gap observer cannot read a current value once a missing change is known", async () => {
  const feed = local({
    n: ordered({
      mode: "dense",
      decode: Number,
      position: (n) => n,
      snapshot: () => Promise.resolve(1),
      readSnapshot: (raw) => ({ at: Number(raw), state: 0 }),
      apply: (state) => state + 1,
    }),
  });
  const observed: unknown[] = [];
  const client = createClient(
    { feed: feed.source },
    {
      clock: fakeClock(),
      trace({ code }) {
        if (code === "gap") observed.push(n.status.getSnapshot());
      },
    },
  );
  const { n } = client.events.feed;
  n.on(() => {});
  await Promise.resolve();
  feed.emit("n", 3);
  client.end();
  expect(observed).toMatchObject([{ phase: "recovering", freshness: "stale", losses: 1 }]);
});

test("a pause is visible to the trace and resuming inside resume does not repeat the decision", () => {
  const feed = local({ n: Number });
  const observed: string[] = [];
  const client = createClient(
    { feed: feed.source },
    {
      clock: fakeClock(),
      trace({ code }) {
        if (code === "pause") observed.push(client.status.feed.getSnapshot().phase);
        if (code === "resume") {
          observed.push(code);
          if (observed.length === 2) client.resume();
        }
      },
    },
  );
  client.events.feed.n.on(() => {});
  client.pause();
  client.resume();
  expect(observed).toEqual(["paused", "resume"]);
  expect(client.status.feed.getSnapshot().ready).toBe(2);
  client.end();
});
