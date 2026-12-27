import { identity } from "./channel.js";
import { list, noop } from "./list.js";
import { positive } from "./time.js";
import type { Channel, Stop, Store } from "./types.js";

/** Show the first change at once, then the newest value at most once per interval in milliseconds
 * while sampling continues. Pausing cancels the timer. Resuming can show a pending value
 * immediately. Event listeners still see every change.
 * @example
 * const forDisplay = (price: Channel<number>) => sampled(price, 100);
 */
export function sampled<T, S>(channel: Channel<T, S>, everyMs: number): Store<S | undefined> {
  const { host, event, label } = identity(channel);
  const { run, report } = host;
  if (!positive(everyMs)) throw new RangeError(`${label}: Set everyMs above zero.`);
  const { getSnapshot, subscribe } = channel.value;
  const listeners = list(run, report, event);
  let value: S | undefined, timer: Stop | undefined, release: Stop | undefined;
  function update() {
    if (run.dead) return clear();
    if (run.paused) return cancel();
    changed();
  }
  let generation = 0;
  function cancel() {
    generation++;
    const stop = timer;
    timer = undefined;
    stop?.();
  }
  function clear() {
    cancel();
    value = undefined;
    run.jobs.delete(update);
    const stop = release;
    release = undefined;
    listeners.clear();
    stop?.();
  }
  // Show a change at once. Hold any later ones until the interval has passed.
  function changed() {
    if (!release) return;
    const next = getSnapshot();
    if (Object.is(next, value)) return;
    // Refusal erases the value immediately, even during a sampling interval.
    if (next === undefined) cancel();
    else {
      if (timer || run.paused) return;
      const turn = ++generation;
      const stop = run.clock.after(everyMs, () => {
        if (turn !== generation || !host.check() || turn !== generation) return;
        timer = undefined;
        changed();
      });
      // Registration can synchronously pause, end or replace this subscription.
      if (turn !== generation) return stop();
      timer = stop;
    }
    value = next;
    listeners.mark();
    listeners.flush();
  }
  return {
    getSnapshot: () => (getSnapshot() === undefined ? undefined : value),
    subscribe(notify) {
      if (run.dead) return noop;
      const remove = listeners.add(notify);
      // A waiting notification can add another reader before subscribe returns.
      if (listeners.size() === 1) {
        run.jobs.add(update);
        try {
          release = subscribe(changed);
          value = getSnapshot();
        } finally {
          if (!release || run.dead) clear();
        }
      }
      return () => {
        if (remove() && !listeners.size()) clear();
      };
    },
  };
}
