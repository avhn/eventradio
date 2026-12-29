import type { Clock } from "eventradio";

/** Keep local elapsed checks steady when the wall clock changes.
 * @example
 * import { createClient } from "eventradio";
 * const live = createClient({}, { clock: localClock() });
 */
export function localClock(read = () => performance.now()): Clock {
  const start = read();
  const wall = Date.now();
  return {
    now: () => wall + (read() - start),
    random: Math.random,
    after(ms, run) {
      let timer: ReturnType<typeof setTimeout>;
      // Wait through every part of a delay that cannot fit in one host timer.
      function arm(left: number) {
        const part = Math.min(left, 2 ** 31 - 1);
        timer = setTimeout(() => {
          if (left > part) arm(left - part);
          else run();
        }, part);
      }
      arm(Math.ceil(ms));
      return () => clearTimeout(timer);
    },
  };
}
