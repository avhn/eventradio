import type { Decoder, Lifecycle, Options, Problem, Scope, Trace, TraceEntry } from "./types.js";

export const noop = () => {};
export type Report = (
  code: Problem["code"],
  event?: string,
  cause?: unknown,
  local?: Options["onError"],
  trace?: Probe,
  action?: string,
) => void;

export type Controls = Parameters<Lifecycle>[0] & {
  foreground?: () => void;
  guard?: (now: number) => void;
};

export interface Run extends Scope {
  dead: boolean;
  paused: boolean;
  returning?: boolean | undefined;
  guard?: Controls["guard"];
  /** The time of the last session check. Use it only until the next call into app code. */
  now: number;
  /** The last check ran cleanup or other due work, which can take longer than a deadline allows. */
  swept: boolean;
  ticket: number;
  depth: number;
  jobs: Set<(wake?: boolean, network?: boolean) => void>;
  onError: Options["onError"];
  trace?:
    | {
        write: Trace;
        ids: Map<object, Map<string | undefined, number>>;
        next: number;
        remaining: number;
      }
    | undefined;
}

export function thenable(result: unknown): result is PromiseLike<unknown> {
  return (
    (typeof result === "object" || typeof result === "function") &&
    typeof (result as PromiseLike<unknown> | null)?.then === "function"
  );
}

export type Probe = (code: TraceEntry["code"], distance?: number) => void;

/** Get the key table for one event, creating it only on first use.
 * @example
 * const room = keysFor(new Map<string, Map<string | undefined, number>>(), "room");
 */
export function keysFor<K, V>(groups: Map<K, Map<string | undefined, V>>, group: K) {
  let keys = groups.get(group);
  if (!keys) groups.set(group, (keys = new Map<string | undefined, V>()));
  return keys;
}

// Ordinals outlive a subscription, not the session. The key never reaches the hook.
export function probe(
  run: Run,
  source: string,
  event?: string,
  group?: object,
  key?: string,
): Probe | undefined {
  if (!run.trace) return;
  let channel: number | undefined;
  return (code, distance) => {
    const log = run.trace;
    if (!log) return;
    if (group && !channel) {
      const ids = keysFor(log.ids, group);
      channel = ids.get(key);
      if (!channel) {
        if (log.next >= 4096 || (log.remaining -= key?.length ?? 0) < 0) return disable();
        ids.set(key, (channel = ++log.next));
      }
    }
    try {
      const { write } = log;
      const result = write({
        source,
        code,
        ...(event && { event, channel: channel! }),
        ...(distance !== undefined && { distance }),
      });
      if (thenable(result)) Promise.resolve(result).catch(disable);
    } catch {
      disable();
    }
  };
  function disable() {
    run.trace = undefined;
  }
}

export const asynchronous = "Use a synchronous decoder.";

let checked: WeakSet<object> | undefined;

/** Remember a decoder that checks its own output before returning it. Reading then again
 * could run an input getter outside the decoder's error handler.
 * @example
 * const count = synchronous(Number);
 */
export function synchronous(decode: Decoder<unknown>) {
  (checked ??= new WeakSet()).add(decode);
  return decode;
}

/** Reject asynchronous results without leaving an unhandled rejection.
 * @example
 * const pending = asyncResult(Promise.resolve(1));
 */
export function asyncResult(value: unknown, decode?: object): value is PromiseLike<unknown> {
  if ((decode && checked?.has(decode)) || !thenable(value)) return false;
  Promise.resolve(value).catch(noop);
  return true;
}

let hints: WeakMap<object, string> | undefined;

/** Read only a hint supplied by the decoder adapter, never a thrown object's properties.
 * @example
 * const hint = decodeHint(decodeError("Check the input against the schema."));
 */
export function decodeHint(cause: unknown) {
  return hints?.get(cause as object);
}

/** Mark a hint as safe to show without inspecting arbitrary thrown values.
 * @example
 * const error = decodeError("Check the input against the schema.");
 */
export function decodeError(hint: string) {
  const error = new TypeError(hint);
  (hints ??= new WeakMap()).set(error, hint);
  return error;
}

export function reporter(run: Run, source: string, trace?: Probe): Report {
  // Only block a cycle back to this source and handler.
  const reporting = new Set<Options["onError"]>();
  return (code, event, cause, handler = run.onError, record = trace, action) => {
    if (run.dead || reporting.has(handler)) return;
    const where = event ? `${source}.${event}` : source;
    const hint =
      (code === "unsupported" && typeof cause === "string") || cause === asynchronous
        ? cause
        : (code === "decode" && decodeHint(cause)) ||
          `Check the ${code === "decode" ? "input" : code === "listener" ? "listener" : "source"}.`;
    const message =
      code === "transport" && cause === undefined
        ? `${where} has no connection. Retrying.`
        : `${where} reported ${code}. ${action ?? hint}`;
    reporting.add(handler);
    try {
      record?.(code === "overflow" || code === "refused" ? code : "error");
      if (run.dead) return;
      const result = handler
        ? handler({ source, ...(event && { event }), code, message, cause })
        : cause === undefined
          ? console.error(message)
          : console.error(message, cause);
      asyncResult(result);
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
    // A retained stop closes over the number only, not the listener or its reporter.
    // It still counts once after a terminal channel has released its listeners.
    let id = ++serial;
    slots.set(id, { id, handle, error });
    return () => {
      const first = id > 0 && !run.dead;
      slots.delete(id);
      id = 0;
      return first;
    };
  }
  function mark() {
    pending = slots.size && serial;
  }
  // Capture the registration's reporter only when a listener returns a promise.
  function rejected(error: Options["onError"]) {
    return (cause: unknown) => report("listener", event, cause, error);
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
          if (thenable(result)) Promise.resolve(result).catch(rejected(error));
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
    clear: () => slots.clear(),
  };
}
