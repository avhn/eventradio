import { expect, test } from "bun:test";
import { createClient, source, type Attempt, type Policy, type Stop } from "eventradio";
import { fakeClock } from "eventradio/testing";

// Keep the same draws and opening times across policy changes.
function outage(options: Policy = {}) {
  const clock = fakeClock([7600 / 15000]);
  const starts: Attempt[] = [];
  let wake: Stop = () => {};
  const feed = source(
    {
      owner: "owned",
      create: () => (attempt) => ({
        start() {
          starts.push(attempt);
        },
        stop() {},
      }),
    },
    { count: Number },
    { retryMinMs: 1000, ...options },
  );
  const live = createClient(
    { feed },
    {
      clock,
      onError() {},
      lifecycle(controls) {
        wake = controls.wake;
        return () => {};
      },
    },
  );
  const stop = live.events.feed.count.on(() => {});
  const status = live.status.feed.getSnapshot;
  const wait = () => status().retryAt! - clock.now();
  for (let i = 0; i < 7; i++) {
    starts[i]!.fail("retry");
    if (i < 6) clock.advance(wait());
  }
  expect(wait()).toBe(22600);
  return { clock, starts, wake, status, live, wait, stop };
}

function baseline(options: Policy) {
  const { clock, starts, live, wait, wake } = outage(options);
  live.pause();
  live.resume();
  expect(wait()).toBe(22600);
  wake();
  expect(starts).toHaveLength(7);
  expect(wait()).toBe(0);
  clock.advance(0);
  starts[7]!.fail("retry");
  expect(wait()).toBe(22600);
  clock.advance(wait());
  wake();
  clock.advance(10000);
  expect(starts).toHaveLength(9);
  expect(wait()).toBe(22600);
  clock.advance(wait());
  starts[9]!.retryAfter(60000, "now");
  starts[9]!.fail("retry");
  wake();
  expect(wait()).toBe(60000);
  live.end();
  expect(clock.pending()).toBe(0);
}

test("1.0.1 keeps the grown window across returns and manual pauses", () => baseline({}));

const fast = { retryOnReturn: true };
test("false keeps the 1.0.1 timeline", () => baseline({ retryOnReturn: false }));

test("one return shortens one wait", () => {
  const { clock, starts, live, wait, wake, status } = outage(fast);
  wake();
  clock.advance(0);
  starts[7]!.fail("retry");
  expect(wait()).toBe(753);
  expect(status().failures).toBe(8);
  clock.advance(752);
  expect(starts).toHaveLength(8);
  clock.advance(1);
  expect(clock.draws()).toBe(8);
  starts[8]!.fail("retry");
  expect(wait()).toBe(22600 - 753);
  clock.advance(wait());
  clock.advance(7400);
  wake();
  starts[9]!.fail("retry");
  expect(wait()).toBe(753);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a flapping network opens as often as without the option and shortens one wait", () => {
  const runs = [{}, fast].map((policy) => {
    const { clock, starts, live, wait, wake } = outage(policy);
    const waits: number[] = [];
    for (let i = 0; i < 10; i++) {
      wake();
      clock.advance(0);
      starts.at(-1)!.fail("retry");
      waits.push(wait());
      clock.advance(1);
    }
    live.end();
    return { starts: starts.length, waits };
  });
  expect(runs[0]).toEqual({ starts: 17, waits: Array<number>(10).fill(22600) });
  expect(runs[1]).toEqual({ starts: 17, waits: [753, ...Array<number>(9).fill(22600)] });
});

test("an opening keeps its deadline even if the network returns at expiry", () => {
  const { clock, starts, live, wait, wake } = outage(fast);
  clock.advance(wait());
  clock.jump(10000);
  wake();
  expect(starts).toHaveLength(8);
  expect(wait()).toBe(753);
  live.end();
});

for (const reason of [
  "refused",
  "unsupported",
  "complete",
  "decode",
  "overflow",
  "now",
  "refresh",
] as const) {
  test(`a return cannot change ${reason} or carry over to another opening`, () => {
    const { clock, starts, live, wait, wake, status } = outage(fast);
    wake();
    clock.advance(0);
    starts[7]!.fail(reason);
    if (reason === "refused" || reason === "unsupported" || reason === "complete") {
      wake();
      expect(status().phase).toBe(reason === "refused" ? "refused" : "ended");
    } else {
      expect(wait()).toBe(reason === "now" || reason === "refresh" ? 0 : 22600);
      clock.advance(wait());
      starts[8]!.fail(reason);
      expect(wait()).toBe(22600);
    }
    live.end();
  });
}

for (const action of ["ready", "release", "pause", "floor"] as const) {
  test(`a return cannot outlive ${action}`, () => {
    const { clock, starts, live, wait, wake, stop } = outage(fast);
    wake();
    clock.advance(0);
    const attempt = starts[7]!;
    if (action === "ready") attempt.ready(() => () => {});
    if (action === "pause") {
      live.pause();
      live.resume();
      attempt.fail("retry");
    }
    if (action === "release") {
      stop();
      live.events.feed.count.on(() => {});
    }
    if (action === "floor") attempt.retryAfter(60000, "now");
    starts.at(-1)!.fail("retry");
    expect(wait()).toBe(action === "floor" ? 60000 : 22600);
    live.end();
  });
}

test("a return behind a server wait cannot save a chance", () => {
  const { clock, starts, live, wait, wake } = outage(fast);
  clock.advance(wait());
  starts[7]!.retryAfter(60000, "now");
  starts[7]!.fail("retry");
  wake();
  expect(wait()).toBe(60000);
  clock.advance(wait());
  starts[8]!.fail("retry");
  expect(wait()).toBe(22600);
  live.end();
});

test("a short server wait delays the opening but does not bank a short retry", () => {
  const { clock, starts, live, wait, wake } = outage(fast);
  clock.advance(wait());
  starts[7]!.retryAfter(5000, "now");
  starts[7]!.fail("retry");
  wake();
  expect(wait()).toBe(5000);
  clock.advance(wait());
  starts[8]!.fail("retry");
  expect(wait()).toBe(22600);
  live.end();
});

test("synchronous failures use only their own source's retry policy", () => {
  const clock = fakeClock();
  let wake: Stop = () => {};
  function failing(policy: Policy) {
    return source(
      {
        owner: "owned",
        create: () => (attempt) => ({
          start() {
            attempt.fail("retry");
          },
          stop() {},
        }),
      },
      { count: Number },
      policy,
    );
  }
  const live = createClient(
    { a: failing(fast), b: failing({}) },
    {
      clock,
      onError() {},
      lifecycle(controls) {
        wake = controls.wake;
        return () => {};
      },
    },
  );
  live.events.a.count.on(() => {});
  live.events.b.count.on(() => {});
  wake();
  clock.advance(0);
  expect(live.status.a.getSnapshot()).toMatchObject({ retryAt: 125, failures: 2 });
  expect(live.status.b.getSnapshot()).toMatchObject({ retryAt: 250, failures: 2 });
  live.end();
});

test("a return without demand does not reserve the next opening", () => {
  const { clock, starts, live, wait, wake, stop } = outage(fast);
  stop();
  wake();
  live.events.feed.count.on(() => {});
  expect(wait()).toBe(22600);
  clock.advance(wait());
  starts[7]!.fail("retry");
  expect(wait()).toBe(22600);
  live.end();
});

// Both runs see the same outage and jitter samples. Only the extra try differs.
function recovery(
  retryOnReturn: boolean,
  edge: number,
  restored: number,
  samples: readonly number[],
  max = 800,
) {
  const clock = fakeClock(samples);
  const starts: number[] = [];
  let wake: Stop = () => {};
  const feed = source(
    {
      owner: "owned",
      create: () => (attempt) => ({
        start() {
          starts.push(clock.now());
          if (clock.now() < restored) attempt.fail("retry");
          else
            attempt.ready((sink) => {
              sink.joined();
              return () => {};
            });
        },
        stop() {},
      }),
    },
    { count: Number },
    { retryOnReturn, retryMinMs: 100, retryMaxMs: max },
  );
  const live = createClient(
    { feed },
    {
      clock,
      onError() {},
      lifecycle(controls) {
        wake = controls.wake;
        return () => {};
      },
    },
  );
  live.events.feed.count.on(() => {});
  clock.advance(edge);
  wake();
  clock.advance(restored + max);
  live.end();
  return starts;
}

test("the original retry at 551 survives a failed extra try at 201", () => {
  expect(recovery(false, 151, 400, [0])).toEqual([0, 50, 150, 151, 551]);
  expect(recovery(true, 151, 400, [0])).toEqual([0, 50, 150, 151, 201, 551]);
});

test("the extra attempt cannot delay recovery across windows and jitter sequences", () => {
  for (const samples of [[0], [0.999], [0.1, 0.9, 0.4, 0, 0.99, 0.2, 0.6]])
    for (const cap of [200, 800, 3200])
      for (const edge of [1, 51, 151, 300, 1100]) {
        const baseline = recovery(false, edge, 5000, samples, cap);
        const accelerated = recovery(true, edge, 5000, samples, cap);
        // Every possible restoration between two openings must still find the next one.
        for (const at of baseline.slice(0, -1)) expect(accelerated).toContain(at);
        expect(accelerated.at(-1)!).toBeLessThanOrEqual(baseline.at(-1)!);
      }
});

test("a server floor on the extra opening wins over the original retry", () => {
  const { clock, starts, live, wait, wake, status } = outage(fast);
  wake();
  clock.advance(0);
  starts[7]!.fail("retry");
  clock.advance(wait());
  starts[8]!.retryAfter(60000, "now");
  starts[8]!.fail("retry");
  expect(wait()).toBe(60000);
  expect(status().failures).toBe(9);
  clock.advance(59999);
  expect(starts).toHaveLength(9);
  clock.advance(1);
  expect(starts).toHaveLength(10);
  live.end();
  expect(clock.pending()).toBe(0);
});

for (const action of ["pause", "release"]) {
  test(`${action} cancels a scheduled extra opening without moving the ordinary retry`, () => {
    const { clock, starts, live, wake, wait, stop } = outage(fast);
    wake();
    clock.advance(0);
    starts[7]!.fail("retry");
    expect(wait()).toBe(753);
    if (action === "pause") {
      live.pause();
      live.resume();
    } else {
      stop();
      live.events.feed.count.on(() => {});
    }
    expect(wait()).toBe(22600);
    clock.advance(22600);
    expect(starts).toHaveLength(9);
    live.end();
  });
}
