import { intercept, type Input } from "./intercept.js";
import { positive, size } from "./time.js";
import type { Attempt, Events, Source, Stop } from "./types.js";

/** Choose at most one fault per input. Probabilities add up to at most one. Unused probability
 * passes the input unchanged. Omit all probabilities to try each fault with a chance of 5 percent.
 * @example
 * const plan: FaultPlan = { seed: 42, repeat: 0.1, cut: 0.05 };
 */
export interface FaultPlan {
  /** Use the same unsigned 32-bit integer and input sequence to repeat a run. */
  readonly seed: number;
  /** Discard this input without announcing a loss. */
  readonly drop?: number;
  /** Deliver this input twice in succession. */
  readonly repeat?: number;
  /** Hold this input for delayMs milliseconds. */
  readonly delay?: number;
  /** Deliver the next input on this join first, or release this one after delayMs milliseconds. */
  readonly reorder?: number;
  /** Give the decoder null instead. A store without a raw input reports a decode failure. */
  readonly corrupt?: number;
  /** Break the connection or borrowed attachment and let the client retry. */
  readonly cut?: number;
  /** Wait this long in milliseconds for a delay or a swap. The default is 25. */
  readonly delayMs?: number;
  /** Keep the latest 512 fault decisions by default. */
  readonly history?: number;
}

/** One fault identifies the affected input without retaining its key or contents.
 * @example
 * const first: Fault = { n: 1, event: "count", action: "drop" };
 */
export interface Fault {
  /** Count all inputs from one, even when a decision falls out of the history. */
  readonly n: number;
  /** This is the event name from the source. */
  readonly event: string;
  /** This is the fault selected for that input. */
  readonly action: "drop" | "repeat" | "delay" | "reorder" | "corrupt" | "cut";
}

function choose(plan: FaultPlan) {
  const actions = ["drop", "repeat", "delay", "reorder", "corrupt", "cut"] as const;
  const chances = actions.map((action) => plan[action]);
  const fallback = chances.every((chance) => chance === undefined) ? 0.05 : 0;
  let total = 0;
  const thresholds = chances.map((chance = fallback) => {
    if (!Number.isFinite(chance) || chance < 0 || (total += chance) > 1)
      throw new RangeError(
        "Check the fault probabilities. Use nonnegative numbers with a total of at most one.",
      );
    return total;
  });
  const { seed, history = 512, delayMs = 25 } = plan;
  if (seed !== seed >>> 0 || !positive(history) || !positive(delayMs))
    throw new RangeError(
      "Check the fault plan. Use a 32-bit unsigned seed and positive integers for history and delayMs.",
    );
  // Keep the fault stream independent of the client's retry jitter.
  let state = seed;
  function next() {
    state = (1664525 * state + 1013904223) >>> 0;
    const sample = state / 2 ** 32;
    return actions[thresholds.findIndex((limit) => sample < limit)];
  }
  return { next, delayMs, history };
}

interface Held {
  input: Input;
  bytes: number;
  due: number;
  until: number;
  cancel: Stop;
}

// A delayed input belongs to its original join, never to the next holder of its key.
function inject(
  attempt: Attempt,
  signal: AbortSignal,
  delayMs: number,
  decide: (swap: boolean) => Fault["action"] | undefined,
) {
  const { limits, clock, fail } = attempt;
  const pending = new Set<Held>();
  let swap: Held | undefined;
  let used = 0;
  function remove(item: Held) {
    item.cancel();
    pending.delete(item);
    used -= item.bytes;
    if (swap === item) swap = undefined;
  }
  signal.addEventListener("abort", () => pending.forEach(remove), { once: true });
  function fresh({ until, input }: Held, now: number) {
    if (now < until) return true;
    if (input.deadline === until && input.expire) input.expire();
    else fail("overflow");
    return false;
  }
  function valid(now: number) {
    if (signal.aborted || !attempt.live() || signal.aborted) return false;
    for (const item of pending) if (!fresh(item, now)) return false;
    return true;
  }
  function wait(input: Input, now: number, reorder: boolean) {
    const bytes = input.bytes ?? size(input.data);
    if (signal.aborted) return;
    if (!positive(bytes) || pending.size >= limits.count || used + bytes > limits.bytes)
      return fail("overflow");
    const due = now + delayMs;
    const until = Math.min(now + limits.ageMs, input.deadline ?? Infinity);
    function wake() {
      const time = clock.now();
      if (!pending.has(item) || !valid(time)) return;
      if (time < due) {
        item.cancel = clock.after(Math.min(due, until) - time, wake);
        return;
      }
      remove(item);
      input.send();
    }
    const item: Held = {
      input,
      bytes,
      due,
      until,
      cancel: clock.after(Math.min(due, until) - now, wake),
    };
    pending.add(item);
    used += bytes;
    if (reorder) swap = item;
  }
  return (input: Input) => {
    const now = clock.now();
    if (!valid(now)) return;
    if (swap && now >= swap.due) {
      const previous = swap;
      remove(previous);
      previous.input.send();
      if (!valid(clock.now())) return;
    }
    const action = decide(!!swap);
    if (swap) {
      const previous = swap;
      remove(previous);
      input.send();
      if (!signal.aborted && fresh(previous, clock.now())) previous.input.send();
    } else if (action === "cut") fail("retry");
    else if (action === "delay" || action === "reorder") wait(input, now, action === "reorder");
    else if (action !== "drop") {
      input.send(action === "corrupt");
      if (action === "repeat" && !signal.aborted) input.send();
    }
  };
}

/** Apply a repeatable plan to the inputs of one source in one test session. The client's clock
 * controls delays. Pending inputs use the source limits per join. Read the log to find a failure,
 * then run the same script with the same seed. A swap consumes two inputs on that join.
 * @example
 * const wire = testSource({ count: Number });
 * const noisy = faults(wire.source, { seed: 7, delay: 0.2, repeat: 0.1 });
 * const clock = fakeClock();
 * const live = createClient({ feed: noisy.source }, { clock });
 * live.events.feed.count.on(console.log);
 * wire.at(0).open();
 * wire.raw("count", 2);
 * clock.advance(25); // Prints 2.
 * const log = noisy.read(); // [{ n: 1, event: "count", action: "delay" }]
 * live.end();
 */
export function faults<E extends Events>(
  source: Source<E>,
  plan: FaultPlan,
): {
  /** Give this source to the test client. */
  readonly source: Source<E>;
  /** Read the retained decisions in order without clearing them. */
  readonly read: () => readonly Fault[];
} {
  const { next, delayMs, history } = choose(plan);
  const log: Fault[] = [];
  let n = 0;
  return {
    source: intercept(
      source,
      () =>
        (attempt, { event, signal }) =>
          inject(attempt, signal, delayMs, (swap) => {
            n++;
            if (swap) return;
            const action = next();
            if (action) {
              if (log.length === history) log.shift();
              log.push(Object.freeze({ n, event, action }));
            }
            return action;
          }),
    ),
    read: () => log.slice(),
  };
}
