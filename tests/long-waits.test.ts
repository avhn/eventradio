import { expect, spyOn, test } from "bun:test";
import { createClient, latest, sampled, type Stop } from "eventradio";
import { testSource } from "eventradio/testing";
import { defaults } from "../src/time.js";

const cap = 2147483647;

// The wall can move independently of the host timer queue.
function host(check: (take: (delay: number) => Stop, jump: (ms: number) => void) => void) {
  const timers = new Map<Stop, number>();
  let now = 0;
  const wall = spyOn(Date, "now").mockImplementation(() => now);
  const { setTimeout, clearTimeout } = globalThis;
  Object.assign(globalThis, {
    setTimeout(run: Stop, ms: number) {
      timers.set(run, ms);
      return run;
    },
    clearTimeout(run: Stop) {
      timers.delete(run);
    },
  });
  try {
    check(
      (delay) => {
        expect([...timers.values()]).toEqual([delay]);
        const run = [...timers.keys()][0]!;
        timers.delete(run);
        return run;
      },
      (ms) => {
        now += ms;
      },
    );
    expect(timers.size).toBe(0);
  } finally {
    Object.assign(globalThis, { setTimeout, clearTimeout });
    wall.mockRestore();
  }
}

test("host timers finish each part even after sleep or a wall correction", () => {
  host((take, jump) => {
    for (const parts of [[0], [cap - 1], [cap], [cap, 1], [cap, cap, 5000]]) {
      let calls = 0;
      const stop = defaults.after(
        parts.reduce((a, b) => a + b),
        () => calls++,
      );
      for (const part of parts) {
        expect(calls).toBe(0);
        const run = take(part);
        jump(part + 10000);
        run();
        jump(-20000);
        run();
      }
      expect(calls).toBe(1);
      stop();
    }
  });
});

test("stopping before or between parts fences even a queued callback", () => {
  host((take) => {
    for (const first of [false, true]) {
      const stop = defaults.after(cap + 1, () => {
        throw new Error("Stopped");
      });
      const run = take(cap);
      if (first) run();
      stop();
      stop();
      run();
    }
  });
});

test("a long sampling period survives the first host timer and ends with the session", () => {
  host((take, jump) => {
    const wire = testSource({ count: latest(Number) });
    const live = createClient({ feed: wire.source });
    const view = sampled(live.events.feed.count, cap + 5000);
    view.subscribe(() => {});
    wire.at(0).open();
    wire.emit("count", 1);
    wire.emit("count", 2);
    jump(cap + 10000);
    take(cap)();
    expect(view.getSnapshot()).toBe(1);
    take(5000)();
    expect(view.getSnapshot()).toBe(2);
    live.end();
  });
});
