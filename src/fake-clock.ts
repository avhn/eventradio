import type { Clock, Stop } from "./types.js";

/** Move time in a test without waiting for real timers.
 * @example
 * const time: FakeClock = fakeClock();
 * time.advance(100);
 */
export interface FakeClock extends Clock {
  /** Run tasks through this many more milliseconds, including new tasks in that interval. */
  readonly advance: (ms: number) => void;
  /** Change the wall time without running tasks. A negative change sets it back. */
  readonly jump: (ms: number) => void;
  /** Count tasks that have not run or been cancelled. */
  readonly pending: () => number;
  /** Count the random samples used so far. */
  readonly draws: () => number;
}

/** Start at zero unless given a time in milliseconds. Repeat the last sample when the list runs out.
 * @example
 * const clock = fakeClock([0, 0.5]);
 * clock.jump(60000);
 * clock.advance(0);
 */
export function fakeClock(samples: readonly number[] = [0], startMs = 0): FakeClock {
  type Task = { at: number; run: Stop; playback: boolean };
  const tasks = new Set<Task>();
  let now = startMs,
    draws = 0;
  function schedule(ms: number, run: Stop, playback = false) {
    const task = { at: now + ms, run, playback };
    tasks.add(task);
    return () => {
      tasks.delete(task);
    };
  }
  const clock: FakeClock & { "eventradio.v1.play": Clock["after"] } = {
    now: () => now,
    random: () => samples[Math.min(draws++, samples.length - 1)] ?? 0,
    pending: () => tasks.size,
    draws: () => draws,
    jump(ms) {
      now += ms;
    },
    after: schedule,
    "eventradio.v1.play": (ms, run) => schedule(ms, run, true),
    advance(ms) {
      if (!Number.isFinite(ms) || ms < 0)
        throw new RangeError("Use a nonnegative delay or call jump to set the clock back.");
      const end = now + ms;
      for (let i = 0; ; i++) {
        let next: Task | undefined;
        // Finish all ordinary work due at this instant before injecting a recorded input.
        for (const task of tasks)
          if (
            !next ||
            task.at < next.at ||
            (task.at === next.at && next.playback && !task.playback)
          )
            next = task;
        if (!next || next.at > end) break;
        if (i >= 10000)
          throw new Error("Too many tasks ran in one advance. Check for a timer loop.");
        now = Math.max(now, next.at);
        tasks.delete(next);
        next.run();
      }
      now = Math.max(now, end);
    },
  };
  return clock;
}
