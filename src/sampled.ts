import { identity } from "./channel.js";
import { list, noop } from "./list.js";
import { positive } from "./time.js";
import type { Channel, Stop, Store } from "./types.js";

/** Follow the newest value at most once per interval, in milliseconds. Event listeners still see every change.
 * @example
 * const forDisplay = (price: Channel<number>) => sampled(price, 100);
 */
export function sampled<T, S>(channel: Channel<T, S>, everyMs: number): Store<S | undefined> {
  const { host, event, label } = identity(channel);
  const { run, report } = host;
  if (!positive(everyMs)) throw new RangeError(`${label}: Set everyMs above zero.`);
  const { getSnapshot, subscribe } = channel.value;
  const listeners = list(run, report, event);
  let count = 0,
    value: S | undefined,
    timer: Stop | undefined,
    release: Stop | undefined;
  function update() {
    if (run.dead) clear();
    else if (run.paused) cancel();
    else if (!Object.is(value, getSnapshot())) changed();
  }
  function cancel() {
    timer?.();
    timer = undefined;
  }
  function clear() {
    cancel();
    value = undefined;
    run.jobs.delete(update);
    const stop = release;
    release = undefined;
    if (count) listeners.clear();
    count = 0;
    stop?.();
  }
  function changed() {
    if (!release || timer || run.paused) return;
    const stop = run.clock.after(everyMs, () => {
      if (timer !== stop || !host.check() || timer !== stop) return;
      timer = undefined;
      const next = getSnapshot();
      if (!Object.is(next, value)) {
        value = next;
        listeners.send();
      }
    });
    timer = stop;
  }
  return {
    getSnapshot: () => (getSnapshot() === undefined ? undefined : value),
    subscribe(notify) {
      if (run.dead) return noop;
      const remove = listeners.add(notify);
      // A waiting notification can add another reader before subscribe returns.
      if (++count === 1) {
        run.jobs.add(update);
        try {
          release = subscribe(changed);
          value = getSnapshot();
        } finally {
          if (!release || run.dead) clear();
        }
      }
      return () => {
        if (remove() && !--count) clear();
      };
    },
  };
}
