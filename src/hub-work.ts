import { thenable } from "./list.js";
import type { Clock, Stop } from "./types.js";

// Reserve space until the application actually stops, even if it ignores cancellation.
export function work(clock: Clock, ageMs: number, limit: number) {
  let pending = 0;
  return function run<T>(
    controller: AbortController,
    start: (live: () => boolean) => T | Promise<T>,
    finish: (result: T | undefined, failure?: 4000 | 4008) => void,
    release: Stop,
  ) {
    const { signal } = controller;
    if (pending >= limit) {
      release();
      finish(undefined, 4008);
      return;
    }
    pending++;
    const deadline = clock.now() + ageMs;
    const live = () => !signal.aborted && clock.now() < deadline;
    let cancel: Stop | undefined;
    function stop() {
      cancel?.();
      signal.removeEventListener("abort", stop);
    }
    function timeout() {
      finish(undefined, 4000);
      controller.abort();
    }
    function expire() {
      if (signal.aborted) return;
      if (live()) cancel = clock.after(deadline - clock.now(), expire);
      else timeout();
    }
    function settle(value?: T) {
      pending--;
      release();
      stop();
      if (signal.aborted) return;
      if (live()) finish(value);
      else timeout();
    }
    let value: T | Promise<T>;
    try {
      value = start(live);
      if (thenable(value)) {
        if (!signal.aborted) {
          signal.addEventListener("abort", stop);
          expire();
        }
        void Promise.resolve(value).then(settle, () => settle());
        return;
      }
    } catch {
      settle();
      return;
    }
    settle(value);
  };
}
