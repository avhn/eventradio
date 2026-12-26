import { asynchronous, asyncResult, noop, type Run } from "./list.js";
import type { Plan, Projector, Writer } from "./rules.js";
import { positive, size } from "./time.js";
import type { Limits, Problem, Stop } from "./types.js";

type Fault = (code?: Problem["code"], cause?: unknown) => void;
// Only true skips decoding. A function resumes projection work instead of delivering input.
// A partial result reports a coverage break and may still contain data to decode.
type Action = boolean | Stop | { problem: () => boolean | Stop | undefined } | undefined;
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
  trace: Writer["trace"],
) {
  const { clock } = run;
  const controller = new AbortController();
  let queue: (Item | undefined)[] | undefined,
    head = 0,
    steps = 0;
  let committed = false,
    due = Infinity,
    deadline = Infinity,
    expired: Stop = overflow;
  function overflow(): undefined {
    fault("overflow");
  }
  const writer: Writer = {
    trace,
    signal: controller.signal,
    clock,
    limits,
    count: 0,
    bytes: 0,
    active: live,
    live() {
      if (!live()) return false;
      if (clock.now() < deadline) return true;
      expired();
      return false;
    },
    lost: fault,
    publish(state, freshness, change) {
      if (!writer.live()) return;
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
    action?: Action,
    until = clock.now() + limits.ageMs,
    expire: Stop = overflow,
  ) {
    if (!live()) return;
    if (
      !positive(bytes) ||
      ++steps > limits.count ||
      ++writer.count > limits.count ||
      (writer.bytes += bytes) > limits.bytes
    )
      return overflow();
    // Only the first arrival owns the drain. Later arrivals share its work limit.
    if (steps > 1 || run.depth >= 32 || publishing()) {
      (queue ??= []).push([raw, bytes, action, until, expire]);
      trace?.("buffer");
      if (steps === 1) defer();
      return;
    }
    drain(raw, bytes, action, until, expire);
  }
  function defer() {
    due = clock.now();
    schedule();
  }
  function take() {
    const item = queue![head]!;
    queue![head++] = undefined;
    return item;
  }
  function drain(raw: unknown, bytes: number, action: Action, until: number, expire: Stop) {
    run.depth++;
    try {
      for (let i = 1; ; i++) {
        deadline = until;
        // Expiring a buffered snapshot breaks the entire opening, not just one route.
        expired = expire;
        if (clock.now() >= deadline) return expired();
        if (typeof action === "object") {
          // Stopping during the notification must not record this same break twice.
          committed = true;
          action = action.problem() || (raw == null ? noop : false);
          committed = false;
          if (!live()) return;
          if (clock.now() >= deadline) return expired();
        }
        if (typeof action === "function") action();
        else {
          const value = action ? raw : decode(raw);
          if (asyncResult(value, action ? undefined : decode)) return fault("decode", asynchronous);
          if (!project) writer.publish(value, "unknown", value);
          else {
            if (!live()) return;
            if (value === undefined) return fault("decode");
            if (project.input(value, writer, bytes, until)) bytes = 0;
          }
        }
        if (bytes) {
          writer.bytes -= bytes;
          writer.count--;
        }
        if (!queue || head === queue.length) project?.drained?.(writer);
        deadline = Infinity;
        if (!queue || head === queue.length) break;
        if (!live()) return;
        if (i === 128) return defer();
        [raw, bytes, action, until, expire] = take();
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
    due: () => due,
    tick(now: number) {
      if (now < due || !queue || publishing()) return;
      due = Infinity;
      drain(...take());
    },
    stop() {
      queue = undefined;
      controller.abort();
      // The head has already committed when a listener stops itself.
      return writer.count > Number(committed);
    },
  };
}
