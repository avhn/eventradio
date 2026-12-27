import { noop } from "./list.js";
import { intercept } from "./intercept.js";
import { positive } from "./time.js";
import type { Clock, Events, Limits, Source } from "./types.js";

/** Choose what can leave a test, including the event name and key. Return only plain JSON data.
 * @example
 * const hideKey = ({ event }: RecordedInput): RecordedInput => ({ event, data: 0 });
 */
export interface RecordedInput {
  /** This is the event name to play back. */
  readonly event: string;
  /** Include the wire key for a keyed event. An empty key is still a key. */
  readonly key?: string;
  /** This is the input to the decoder, or the value for an already decoded fixture or store. */
  readonly data: unknown;
}

/** Save this detached result as JSON. A recording contains inputs, not connection state.
 * @example
 * const empty: Recording = { version: 1, evicted: 0, rows: [] };
 */
export interface Recording {
  /** This identifies the format of the saved data. */
  readonly version: 1;
  /** Count inputs that could not be stored or no longer fit. Intentional omissions do not count. */
  readonly evicted: number;
  /** Read the remaining inputs in arrival order, including ties. */
  readonly rows: readonly (RecordedInput & {
    /** This many milliseconds elapsed since the first connection attempt. */
    readonly ms: number;
  })[];
}

// Never call getters or toJSON methods or read an inherited key from a redacted object.
export function field(value: unknown, name: string): unknown {
  if (!value || typeof value !== "object") throw new TypeError();
  const property = Object.getOwnPropertyDescriptor(value, name);
  if (property && !("value" in property)) throw new TypeError();
  return property?.value;
}

// Charge each visit so even shared subtrees have bounded expansion.
function plain(value: unknown, remaining: number) {
  function copy(item: unknown, depth: number): unknown {
    if (depth > 64 || --remaining < 0) throw new RangeError();
    if (item === null || typeof item === "boolean" || Number.isFinite(item)) return item;
    if (typeof item === "string" && (remaining -= item.length) >= 0) return item;
    if (!item || typeof item !== "object") throw new TypeError();
    const array = Array.isArray(item);
    const prototype: unknown = Object.getPrototypeOf(item);
    if (!array && prototype !== null && prototype !== Object.prototype) throw new TypeError();
    if (array && item.length > remaining) throw new RangeError();
    const names = Object.keys(item);
    if (array) {
      if (names.length !== item.length) throw new TypeError();
      return names.map((name, i) => {
        if (name !== String(i)) throw new TypeError();
        return copy(field(item, name), depth + 1);
      });
    }
    const result = Object.create(null) as Record<string, unknown>;
    for (const name of names) {
      if ((remaining -= name.length) < 0) throw new RangeError();
      result[name] = copy(field(item, name), depth + 1);
    }
    return result;
  }
  return copy(value, 0);
}

// Store text, never a reference the producer or the redactor can still change.
export function encode(input: unknown, ms: number, bytes: number): string {
  const event = field(input, "event"),
    key = field(input, "key"),
    data = field(input, "data");
  if (
    !Number.isFinite(ms) ||
    ms < 0 ||
    ms > Number.MAX_SAFE_INTEGER ||
    typeof event !== "string" ||
    !event ||
    (key !== undefined && typeof key !== "string") ||
    event.length + (key?.length ?? 0) > bytes / 3
  )
    throw new TypeError();
  const text = JSON.stringify({ ms, event, key, data: plain(data, bytes / 3) });
  if (text.length * 3 > bytes) throw new RangeError();
  return text;
}

export const maximum = { count: 8192, bytes: 4 * 1024 * 1024 };

/** Wrap one source for one test session. Only the returned event, optional key and data are kept.
 * The wrapper sees only inputs routed to existing joins, including during keepMs. Subscribe
 * to every channel you need. Zero evictions does not mean every source input was captured.
 * Give a synchronous redactor. Returning undefined skips the input. Use synthetic data and plain
 * JSON with at most 64 levels of nesting. A throw, invalid data or an oversized result adds one
 * eviction without changing the original delivery.
 * @example
 * const wire = testSource({ price: Number });
 * const tape = record(wire.source, { redact: ({ event }) => ({ event, data: 20 }) });
 * const live = createClient({ feed: tape.source }, { clock: fakeClock() });
 * live.events.feed.price.on(console.log);
 * wire.at(0).open();
 * wire.raw("price", 23);
 * live.end();
 * const saved = tape.read();
 */
export function record<E extends Events>(
  source: Source<E>,
  options: {
    /** Return the entire safe input. Never mutate the original value. */
    readonly redact: (input: RecordedInput) => RecordedInput | undefined;
    /** Keep 512 inputs, 256 KiB and 60 seconds by default. Allow at most 8192 rows and 4 MiB.
     * Each row costs three bytes per JSON code unit. Expiry runs on arrival and read. */
    readonly limits?: Partial<Limits>;
  },
): {
  /** Give this source to the client instead of the original. */
  readonly source: Source<E>;
  /** Read a detached copy, including after the client ends. */
  readonly read: () => Recording;
} {
  if (typeof options?.redact !== "function")
    throw new TypeError("Cannot record this source. Supply a redact function.");
  const { redact, limits = {} } = options;
  const { count = 512, bytes = 262144, ageMs = 60000 } = limits;
  if (![count, bytes, ageMs].every(positive) || count > maximum.count || bytes > maximum.bytes)
    throw new RangeError(
      "Check the recording limits. Use positive integers up to 8192 rows and 4 MiB.",
    );
  const rows = new Map<number, { ms: number; text: string }>();
  let clock: Clock | undefined;
  let last = 0,
    ms = 0,
    first = 0,
    used = 0,
    evicted = 0;
  function discard() {
    used -= rows.get(first)!.text.length * 3;
    rows.delete(first++);
    evicted++;
  }
  function expire() {
    if (!clock) return;
    const now = clock.now();
    ms += Math.max(0, now - last);
    while (rows.size && (now < last || ms - rows.get(first)!.ms >= ageMs)) discard();
    if (now < last) first++; // Retire unfinished rows too.
    last = now;
  }
  function insert(index: number, at: number, text: string) {
    if (index < first || ms - at >= ageMs) {
      evicted++;
      return;
    }
    // Only inputs nested in redaction or encoding can already occupy this slot.
    for (let i = first + rows.size; i > index; i--) rows.set(i, rows.get(i - 1)!);
    rows.set(index, { ms: at, text });
    used += text.length * 3;
    while (rows.size > count || used > bytes) discard();
  }
  return {
    source: intercept(source, (scope) => {
      clock = scope.clock;
      last = clock.now();
      return (_, { event, key, signal }) =>
        ({ data, send }) => {
          expire();
          const at = ms,
            index = first + rows.size;
          try {
            const safe = redact({ event, ...(key !== undefined && { key }), data });
            // Do not probe an untrusted record for a then property. It might be a getter.
            if (safe instanceof Promise) {
              safe.catch(noop);
              evicted++;
            } else if (safe !== undefined && !signal.aborted) {
              const text = encode(safe, at, bytes);
              if (signal.aborted) return;
              insert(index, at, text);
            }
          } catch {
            evicted++;
          }
          send();
        };
    }),
    read() {
      expire();
      return {
        version: 1,
        evicted,
        rows: Array.from(
          rows.values(),
          ({ text }) => JSON.parse(text) as Recording["rows"][number],
        ),
      };
    },
  };
}
