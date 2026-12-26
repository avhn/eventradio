import { asynchronous, noop, thenable, type Run } from "./list.js";
import type { Plan, Projector, Writer } from "./rules.js";
import { positive, size } from "./time.js";
import type { Limits, Problem, Stop } from "./types.js";

type Fault = (code: Problem["code"], cause?: unknown) => void;
// Only true skips decoding. A function resumes projection work instead of delivering input.
type Action = boolean | Stop | undefined;
type Item = [raw: unknown, bytes: number, action: Action, until: number, expire: Stop];

// There is no queue on an ordinary delivery. Reentry puts the raw input behind
// the current publication, even if it happens in the decoder itself.
export function dispatch(
  run: Run,
  limits: Limits,
  decode: Plan["decode"],
  project: Projector | undefined,
  live: () => boolean,
  publish: Writer["publish"],
  fault: Fault,
  schedule: Stop,
  publishing: () => boolean,
) {
  const { clock } = run;
  const controller = new AbortController();
  let queue: (Item | undefined)[] | undefined,
    head = 0,
    used = 0,
    count = 0,
    steps = 0;
  let committed = false,
    due = Infinity,
    expires = Infinity,
    deadline = Infinity,
    expired: Stop = overflow;
  function overflow(): undefined {
    fault("overflow");
  }
  function charge(bytes: number) {
    return positive(bytes) && ++count <= limits.count && (used += bytes) <= limits.bytes;
  }
  function release(bytes: number) {
    used -= bytes;
    if (!--count) expires = Infinity;
  }
  function reserve(bytes: number) {
    if (!live()) return;
    if (!charge(bytes)) return overflow();
    if (expires === Infinity) {
      expires = clock.now() + limits.ageMs;
      schedule();
    }
    return () => {
      if (bytes) release(bytes);
      bytes = 0;
    };
  }
  const writer: Writer = {
    signal: controller.signal,
    clock,
    limits,
    live,
    lost: () => fault("loss"),
    reserve,
    publish(state, freshness, change) {
      if (!live()) return;
      if (clock.now() >= deadline) return expired();
      if (state === undefined) return fault("decode");
      committed = true;
      publish(state, freshness, change);
      committed = false;
    },
    run: (step) => enter(undefined, 1, step),
  };
  function enter(
    raw: unknown,
    bytes = size(raw),
    action: Action,
    until = clock.now() + limits.ageMs,
    expire: Stop = overflow,
  ) {
    if (!live()) return;
    if (!charge(bytes) || ++steps > limits.count) return overflow();
    // Only the first arrival owns the drain. Later arrivals share its work limit.
    if (steps > 1 || run.depth >= 32 || publishing()) {
      (queue ??= []).push([raw, bytes, action, until, expire]);
      if (steps === 1) defer();
      return;
    }
    drain(raw, bytes, action, until, expire);
  }
  function defer() {
    due = clock.now();
    schedule();
  }
  function drain(raw: unknown, bytes: number, action: Action, until: number, expire: Stop) {
    run.depth++;
    try {
      for (let i = 1; ; i++) {
        deadline = until;
        // Expiring a buffered snapshot breaks the entire opening, not just one route.
        expired = expire;
        if (clock.now() >= deadline) return expired();
        if (typeof action === "function") action();
        else {
          const value = action ? raw : decode(raw);
          if (thenable(value)) {
            Promise.resolve(value).catch(noop);
            return fault("decode", asynchronous);
          }
          if (!project) writer.publish(value, "unknown", value);
          else {
            if (!live()) return;
            if (value === undefined) return fault("decode");
            project.input(value, writer);
          }
        }
        deadline = Infinity;
        release(bytes);
        if (!queue || head === queue.length) break;
        if (i === 128) return defer();
        [raw, bytes, action, until, expire] = queue[head]!;
        queue[head++] = undefined;
      }
      queue = undefined;
      steps = head = 0;
    } catch (cause) {
      fault("decode", cause);
    } finally {
      run.depth--;
    }
  }
  return {
    enter,
    writer,
    due: () => Math.min(due, expires),
    tick(now: number) {
      if (now >= expires) return overflow();
      if (now < due || !queue || publishing()) return;
      due = Infinity;
      const item = queue[head]!;
      queue[head++] = undefined;
      drain(...item);
    },
    stop() {
      queue = undefined;
      controller.abort();
      // The head has already committed when a listener stops itself.
      return count > Number(committed);
    },
  };
}
