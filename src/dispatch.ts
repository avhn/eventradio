import { asynchronous, asyncResult, noop, type Run } from "./list.js";
import type { Plan, Projector, Writer } from "./rules.js";
import { positive, size } from "./time.js";
import type { Limits, Problem, Stop } from "./types.js";

type Fault = (code?: Problem["code"], cause?: unknown, skip?: boolean) => void;
// Only true skips decoding. A function resumes projection work instead of delivering input.
// A partial result reports a coverage break and may still contain data to decode.
export type Action =
  boolean | Stop | [cause: unknown, decoded: boolean | Stop | undefined] | undefined;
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
  const commit: Writer["publish"] = (state, freshness, change) => {
    committed = true;
    publish(state, freshness, change);
    committed = false;
  };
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
      if (run.now < deadline) return true;
      expired();
      return false;
    },
    lost: fault,
    problem(cause) {
      // Stopping during the notification must not count this break twice.
      committed = true;
      fault("decode", cause, true);
      committed = false;
    },
    commit,
    publish(state, freshness, change) {
      if (writer.live()) commit(state, freshness, change);
    },
    run(step) {
      if (live()) enter(undefined, 1, step);
    },
  };
  function enter(
    raw: unknown,
    bytes = size(raw),
    action?: Action,
    until?: number,
    expire: Stop = overflow,
    receipt?: (now: number) => Stop | false | undefined,
  ) {
    // Internal steps have just checked the clock. A receipt can run overdue callbacks,
    // so reserve its place and charge before checking the source.
    const now = receipt ? clock.now() : run.now;
    until ??= now + limits.ageMs;
    const full =
      !positive(bytes) ||
      ++steps > limits.count ||
      ++writer.count > limits.count ||
      (writer.bytes += bytes) > limits.bytes;
    const buffered = !full && (steps > 1 || run.depth >= 32 || publishing());
    if (buffered) (queue ??= []).push([raw, bytes, action, until, expire]);
    const settle = receipt?.(now);
    if (settle === false || writer.signal.aborted) return;
    if (full) overflow();
    else if (buffered) {
      trace?.("buffer");
      if (steps === 1) defer();
    } else drain(raw, bytes, action, until, expire);
    settle?.();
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
        if (run.now >= deadline) return expired();
        if (typeof action === "object") {
          writer.problem(action[0]);
          action = action[1] || (raw == null ? noop : false);
          if (!writer.live()) return;
        }
        let value: unknown, cause: unknown;
        try {
          if (typeof action === "function") action();
          else value = action ? raw : decode(raw);
        } catch (error) {
          // Worker failures throw in a deferred action at their place in the queue.
          cause = error;
          action = undefined;
        }
        if (value !== undefined) {
          if (asyncResult(value, action ? undefined : decode)) return fault("decode", asynchronous);
          if (!project) writer.publish(value, "unknown", value);
          else {
            if (!live()) return;
            if (project.input(value, writer, bytes, until)) bytes = 0;
          }
        } else if (typeof action !== "function") {
          // Only ordered rules have a position to retain, even before the first one arrives.
          if (project?.retain !== undefined) return fault("decode", cause);
          writer.problem(cause);
        }
        if (bytes) {
          writer.bytes -= bytes;
          writer.count--;
        }
        if (!queue?.[head]) project?.drained?.(writer);
        deadline = Infinity;
        if (!queue?.[head]) break;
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
      run.now = clock.now();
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
