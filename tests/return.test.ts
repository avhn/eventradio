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

type Reply = number | "hang" | "refresh" | "limit";
const actions = [
  "wake",
  "pause",
  "resume",
  "hide",
  "show",
  "release",
  "subscribe",
  "wait",
] as const;
type Step = readonly [ms: number, action: (typeof actions)[number], jump?: number];

// Elapsed time drives the server even when the client's wall clock moves.
function timeline(
  policy: Policy,
  samples: number[],
  restored: number,
  answer: (at: number) => Reply,
  steps: readonly Step[],
) {
  const clock = fakeClock(samples);
  let offset = 0,
    active = 0,
    peak = 0,
    recovered = Infinity;
  const elapsed = () => clock.now() - offset;
  const starts: number[] = [];
  let wake: Stop = () => {},
    hide = wake,
    show = wake;
  const feed = source(
    {
      owner: "owned",
      create: () => (attempt) => ({
        start() {
          peak = Math.max(peak, ++active);
          const at = elapsed();
          starts.push(clock.now());
          if (at >= restored) {
            recovered = Math.min(recovered, at);
            attempt.ready((sink) => {
              sink.joined();
              return () => {};
            });
            return;
          }
          const reply = answer(at);
          if (reply === "hang") return;
          if (reply === "refresh" && !attempt.refresh) return attempt.fail("refresh");
          if (reply === "limit") attempt.retryAfter(120, "now");
          if (typeof reply === "number" && reply > 0)
            clock.after(reply, () => attempt.fail("retry"));
          else attempt.fail("retry");
        },
        stop() {
          active--;
        },
      }),
    },
    { count: Number },
    { retryMinMs: 100, retryMaxMs: 800, connectTimeoutMs: 500, ...policy },
  );
  const live = createClient(
    { feed },
    {
      clock,
      onError() {},
      lifecycle(controls) {
        ({ wake, pause: hide, resume: show } = controls);
        return () => {};
      },
    },
  );
  const subscribe = () => live.events.feed.count.on(() => {});
  let stop = subscribe();
  for (const [ms, action, jump] of steps) {
    clock.advance(ms);
    if (recovered !== Infinity) break;
    if (jump) {
      clock.jump(jump);
      offset += jump;
      live.resume();
    }
    if (action === "wake") wake();
    if (action === "pause") live.pause();
    if (action === "resume") live.resume();
    if (action === "hide") hide();
    if (action === "show") show();
    if (action === "release") {
      stop();
      stop = () => {};
    }
    if (action === "subscribe") {
      stop();
      stop = subscribe();
    }
  }
  if (recovered === Infinity) {
    show();
    live.resume();
    stop();
    subscribe();
    clock.advance(10000);
  }
  live.end();
  expect(peak).toBe(1);
  return { starts, recovered, draws: clock.draws() };
}

for (const [name, reply, restored, end, jump] of [
  ["hung opening", "hang", 400, 551, 0],
  ["late failure", 375, 400, 551, 0],
  ["second wake", 100, 250, 250, 0],
  ["credential refresh", "refresh", 400, 551, 0],
  ["clock correction", 0, 251, 251, -100],
] as const) {
  test(`the ordinary retry survives an extra try: ${name}`, () => {
    const steps = [
      [151, "wake"],
      [end - 151, end === 551 ? "wait" : "wake", jump],
      [800, "wait"],
    ] as const;
    const run = (policy: Policy) =>
      timeline(policy, [0], restored, (at) => (at === 201 ? reply : 0), steps);
    const off = run({});
    expect(off.starts).toEqual([0, 50, 150, 151, end + jump]);
    expect(run(fast)).toEqual({
      ...off,
      starts: [0, 50, 150, 151, 201, ...(reply === "refresh" ? [201] : []), end + jump],
    });
  });
}

test("seeded outages never recover later than the ordinary schedule", () => {
  let seed = 4567;
  const pick = (n: number) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return Math.floor((seed / 2 ** 32) * n);
  };
  for (let i = 0; i < 500; i++) {
    const samples = Array.from({ length: 40 }, () => pick(1000) / 1000);
    const replies = Array.from(
      { length: 80 },
      () => ([0, 0, 0, "hang", "refresh", 75, 375, 650] as const)[pick(8)]!,
    );
    // Both clients receive the same rate limit. A limit seen only by an extra
    // request must win even if the other client could have recovered earlier.
    const initial: Reply = pick(4) ? 0 : "limit";
    const answer = (at: number): Reply =>
      at === 0 ? initial : at < 250 ? 0 : (replies[Math.floor(at / 50)] ?? 0);
    const restored = 300 + pick(2500);
    const steps = [
      [251, "wake"],
      ...Array.from(
        { length: 24 },
        () =>
          [
            1 + pick(180),
            actions[pick(12)] ?? "wait",
            pick(6) ? 0 : [-1200, -100, 200][pick(3)]!,
          ] as const,
      ),
    ] as const;
    const run = (policy: Policy) => timeline(policy, samples, restored, answer, steps);
    const off = run({});
    expect(off.recovered).toBeFinite();
    expect(run({ retryOnReturn: false })).toEqual(off);
    expect(run(fast).recovered, `timeline ${i}`).toBeLessThanOrEqual(off.recovered);
  }
});
