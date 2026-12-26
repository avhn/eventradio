import type { Options, Problem, Scope, Stop } from "./types.js";

export const noop = () => {};
export type Report = (
  code: Problem["code"],
  event?: string,
  cause?: unknown,
  local?: Options["onError"],
) => void;

export interface Run extends Scope {
  dead: boolean;
  paused: boolean;
  ticket: number;
  depth: number;
  jobs: Set<Stop>;
  onError: Options["onError"];
}

export function thenable(result: unknown): result is PromiseLike<unknown> {
  return typeof (result as PromiseLike<unknown> | null)?.then === "function";
}

export const asynchronous = "Use a synchronous decoder.";

export function reporter(run: Run, source: string): Report {
  // Only block a cycle back to this source and handler.
  const reporting = new Set<Options["onError"]>();
  return (code, event, cause, handler = run.onError) => {
    if (run.dead || reporting.has(handler)) return;
    const where = event ? `${source}.${event}` : source;
    const hint =
      (code === "unsupported" && typeof cause === "string") || cause === asynchronous
        ? cause
        : `Check the ${code === "decode" ? "input" : code === "listener" ? "listener" : "source"}.`;
    const message =
      code === "transport" && cause === undefined
        ? `${where} has no connection. Retrying.`
        : `${where} reported ${code}. ${hint}`;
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
  handle: ((value: unknown) => unknown) | undefined;
  error: Options["onError"];
}

// Removal takes effect even in a walk. A new slot must wait for the next publication,
// including when it is added to a different list, such as the value watchers.
export function list(run: Run, report: Report, event?: string) {
  const slots: Slot[] = [];
  let walking = false,
    removed = false,
    pending = 0,
    serial = 0;
  function add(handle: (value: unknown) => unknown, error?: Options["onError"]) {
    if (run.dead) return () => false;
    const slot: Slot = { id: ++serial, handle, error };
    slots.push(slot);
    return () => {
      if (!slot.handle || run.dead) return false;
      slot.handle = slot.error = undefined;
      if (walking) removed = true;
      else slots.splice(slots.indexOf(slot), 1);
      return true;
    };
  }
  function mark() {
    pending = slots.length && serial;
  }
  function flush(value?: unknown) {
    if (!pending || walking) return false;
    walking = true;
    do {
      const ceiling = pending;
      pending = 0;
      for (let i = 0, n = slots.length; !run.dead && i < n; i++) {
        const slot = slots[i]!;
        if (slot.id > ceiling) break;
        if (!slot.handle) continue;
        const error = slot.error;
        try {
          const result = slot.handle(value);
          if (thenable(result))
            Promise.resolve(result).catch((cause) => report("listener", event, cause, error));
        } catch (cause) {
          report("listener", event, cause, error);
        }
      }
    } while (pending);
    walking = false;
    if (removed) {
      let keep = 0;
      for (const slot of slots) if (slot.handle) slots[keep++] = slot;
      slots.length = keep;
      removed = false;
    }
    return true;
  }
  return {
    add,
    mark,
    flush,
    send(value?: unknown) {
      mark();
      flush(value);
    },
    clear() {
      for (const slot of slots) slot.handle = slot.error = undefined;
      slots.length = 0;
    },
  };
}
