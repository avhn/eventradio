import { expect, test } from "bun:test";
import { createClient, source, type Attempt, type Lifecycle } from "eventradio";
import { testSource } from "eventradio/testing";
import { setup } from "./helper.js";

function session(hidden = false) {
  const time = setup();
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
    { n: Number },
    { retryMinMs: 30000 },
  );
  let controls: Parameters<Lifecycle>[0];
  let detached = 0;
  const live = createClient(
    { feed },
    {
      ...time,
      lifecycle(actions) {
        controls = actions;
        if (hidden) actions.pause();
        return () => {
          detached++;
          actions.resume();
          actions.wake();
        };
      },
    },
  );
  const stop = live.events.feed.n.on(() => {});
  return {
    ...time,
    live,
    stop,
    attempts,
    controls: controls!,
    status: live.status.feed.getSnapshot,
    detached: () => detached,
  };
}

test("an initial lifecycle pause precedes demand and cannot undo a manual pause", () => {
  const { controls, live, attempts, detached, status, clock } = session(true);
  expect(status().phase).toBe("paused");
  live.resume();
  controls.wake();
  live.pause();
  controls.resume();
  expect(attempts).toHaveLength(0);
  expect(clock.pending()).toBe(0);
  live.resume();
  expect(attempts).toHaveLength(1);
  controls.pause();
  controls.pause();
  expect(attempts[0]!.signal.aborted).toBe(true);
  live.end();
  live.end();
  controls.resume();
  controls.wake();
  expect(detached()).toBe(1);
  expect(attempts).toHaveLength(1);
  expect(clock.pending()).toBe(0);
});

test("a return consumes one wait without resetting the failure streak or banking another retry", () => {
  const { attempts, controls, status, clock, live } = session();
  controls.wake();
  attempts[0]!.fail("retry");
  expect(status().retryAt).toBe(15000);
  clock.advance(1000);
  controls.wake();
  controls.wake();
  clock.advance(0);
  expect(attempts).toHaveLength(2);
  attempts[1]!.fail("retry");
  expect(status()).toMatchObject({ retryAt: 16000, failures: 2 });
  clock.advance(1000);
  controls.pause();
  controls.resume();
  clock.advance(0);
  expect(attempts).toHaveLength(3);
  attempts[2]!.fail("refused");
  controls.pause();
  controls.resume();
  controls.wake();
  clock.advance(60000);
  expect(status().phase).toBe("refused");
  expect(attempts).toHaveLength(3);
  live.end();
  expect(clock.pending()).toBe(0);
});

for (const elapsed of [10, 8 * 3600000])
  test(`overlapping returns after ${elapsed} ms retry a synchronous failure once`, () => {
    const time = setup();
    let starts = 0;
    const feed = source(
      {
        owner: "owned",
        create: () => (attempt) => ({
          start() {
            starts++;
            attempt.fail("retry");
          },
          stop() {},
        }),
      },
      { n: Number },
    );
    let controls: Parameters<Lifecycle>[0];
    const live = createClient(
      { feed },
      {
        ...time,
        lifecycle(actions) {
          controls = actions;
          return () => {};
        },
      },
    );
    live.events.feed.n.on(() => {});
    time.clock.jump(elapsed);
    controls!.wake();
    controls!.wake();
    time.clock.advance(0);
    expect(starts).toBe(2);
    expect(live.status.feed.getSnapshot().retryAt).toBe(elapsed + 250);
    live.end();
    expect(time.clock.pending()).toBe(0);
  });

test("a return while blocked can shorten local backoff but not a server floor", () => {
  const { attempts, controls, status, clock, live, stop } = session();
  attempts[0]!.retryAfter(8000, "now");
  attempts[0]!.fail("retry");
  live.pause();
  controls.pause();
  clock.advance(1000);
  controls.wake();
  controls.resume();
  expect(status().phase).toBe("paused");
  expect(clock.pending()).toBe(0);
  live.resume();
  expect(status().retryAt).toBe(8000);
  controls.wake();
  clock.advance(6999);
  expect(attempts).toHaveLength(1);
  clock.advance(1);
  expect(attempts).toHaveLength(2);
  attempts[1]!.fail("retry");
  stop();
  controls.wake();
  clock.advance(90000);
  expect(attempts).toHaveLength(2);
  live.end();
});

test("a late wake expires a live deadline first and does not skip the resulting backoff", () => {
  const { attempts, controls, status, clock, live } = session();
  clock.jump(10000);
  controls.wake();
  controls.wake();
  clock.advance(0);
  expect(status()).toMatchObject({ phase: "waiting", retryAt: 25000 });
  expect(attempts).toHaveLength(1);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a return during pause waits for every source to detach and respects a later blocker", () => {
  const time = setup();
  const a = testSource({ n: Number });
  const b = testSource({ n: Number });
  let controls: Parameters<Lifecycle>[0];
  const live = createClient(
    { a: a.source, b: b.source },
    {
      ...time,
      lifecycle(actions) {
        controls = actions;
        return () => {};
      },
    },
  );
  live.events.a.n.on(() => {});
  live.events.b.n.on(() => {});
  a.at(0).open();
  b.at(0).open();
  a.at(0).joins[0]!.signal.addEventListener("abort", () => {
    controls.resume();
    live.pause();
  });
  controls!.pause();
  expect([a.starts, b.starts, a.at(0).stops, b.at(0).stops]).toEqual([1, 1, 1, 1]);
  live.resume();
  expect([a.starts, b.starts]).toEqual([2, 2]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a network return may expedite a failure that arrived after foreground reconciliation", async () => {
  const { controls, attempts, clock, live } = session(true);
  controls.resume();
  await Promise.resolve();
  attempts[0]!.fail("retry");
  controls.wake();
  clock.advance(0);
  expect(attempts).toHaveLength(2);
  live.end();
});
