import type { Lifecycle, Options, Problem, Scope } from "./types.js";

export const noop = () => {};
export type Report = (
  code: Problem["code"],
  event?: string,
  cause?: unknown,
  local?: Options["onError"],
  action?: string,
) => void;

export type Controls = Parameters<Lifecycle>[0] & { guard?: (now: number) => void };

export interface Run extends Scope {
  dead: boolean;
  paused: boolean;
  returning?: boolean | undefined;
  guard?: Controls["guard"];
  ticket: number;
  depth: number;
  jobs: Set<(wake?: boolean) => void>;
  onError: Options["onError"];
}

export function thenable(result: unknown): result is PromiseLike<unknown> {
  return typeof (result as PromiseLike<unknown> | null)?.then === "function";
}

export const asynchronous = "Use a synchronous decoder.";

export function reporter(run: Run, source: string): Report {
  // Only block a cycle back to this source and handler.
  const reporting = new Set<Options["onError"]>();
  return (code, event, cause, handler = run.onError, action) => {
    if (run.dead || reporting.has(handler)) return;
    const where = event ? `${source}.${event}` : source;
    const hint =
      (code === "unsupported" && typeof cause === "string") || cause === asynchronous
        ? cause
        : `Check the ${code === "decode" ? "input" : code === "listener" ? "listener" : "source"}.`;
    const message =
      code === "transport" && cause === undefined
        ? `${where} has no connection. Retrying.`
        : `${where} reported ${code}. ${action ?? hint}`;
    reporting.add(handler);
    try {
      const result = handler
        ? handler({ source, ...(event && { event }), code, message, cause })
        : cause === undefined
          ? console.error(message)
          : console.error(message, cause);
      if (thenable(result)) Promise.resolve(result).catch(noop);
    } catch {
      // A reporter must not turn one listener's error into another's.
    } finally {
      reporting.delete(handler);
    }
  };
}

interface Slot {
  id: number;
  handle: (value: unknown) => unknown;
  error: Options["onError"];
}

// Removal takes effect even in a walk. A new slot must wait for the next publication,
// including when it is added to a different list, such as the value watchers.
export function list(run: Run, report: Report, event?: string) {
  const slots = new Map<number, Slot>();
  let walking = false,
    serial = 0,
    pending = 0;
  function add(handle: (value: unknown) => unknown, error?: Options["onError"]) {
    if (run.dead) return () => false;
    const id = ++serial;
    slots.set(id, { id, handle, error });
    return () => !run.dead && slots.delete(id);
  }
  function mark() {
    pending = slots.size && serial;
  }
  function flush(value?: unknown) {
    if (!pending || walking) return false;
    walking = true;
    do {
      const ceiling = pending;
      pending = 0;
      for (const { id, handle, error } of slots.values()) {
        if (run.dead || id > ceiling) break;
        try {
          const result = handle(value);
          if (thenable(result))
            Promise.resolve(result).catch((cause) => report("listener", event, cause, error));
        } catch (cause) {
          report("listener", event, cause, error);
        }
      }
    } while (pending);
    walking = false;
    return true;
  }
  return {
    add,
    size: () => slots.size,
    mark,
    flush,
    send(value?: unknown) {
      mark();
      flush(value);
    },
    clear: () => slots.clear(),
  };
}
