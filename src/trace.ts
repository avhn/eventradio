import { defaults, positive } from "./time.js";
import type { Clock, Limits, Trace, TraceEntry } from "./types.js";

/** One decision with its place and time in the recording.
 * @example
 * const time = (row: Row) => row.ms;
 */
export interface Row extends TraceEntry {
  /** Decisions are numbered from one, even when older rows are gone. */
  readonly n: number;
  /** This is elapsed time in milliseconds since the recorder started. */
  readonly ms: number;
}

/** A read returns an immutable copy of the history still available.
 * @example
 * const retained = (report: Report) => report.rows.length;
 */
export interface Report {
  /** This identifies the report format. */
  readonly version: 1;
  /** This counts all rows removed by the size and age limits. */
  readonly evicted: number;
  /** The oldest retained decision comes first. */
  readonly rows: readonly Row[];
}

/** Keep one recorder per session. Reading it never subscribes to an event.
 * @example
 * const recorder: Recorder = createRecorder();
 */
export interface Recorder {
  /** Pass this hook to the client when you create it. */
  readonly trace: Trace;
  /** Read the retained decisions without clearing them. */
  readonly read: () => Report;
}

const codes = [
  "attempt",
  "open",
  "down",
  "retry",
  "refused",
  "rebuild",
  "join",
  "joined",
  "leave",
  "loss",
  "gap",
  "buffer",
  "duplicate",
  "replay",
  "expired",
  "snapshot",
  "restored",
  "accept",
  "current",
  "hint",
  "refresh",
  "overflow",
  "pause",
  "resume",
  "wake",
  "error",
  "end",
] as const satisfies readonly TraceEntry["code"][];

/** Keep a bounded history of decisions, without payloads, keys or error messages.
 * The recorder retains source and event names. Use public names for both.
 * @example
 * const recorder = createRecorder();
 * const client = createClient({}, { trace: recorder.trace });
 * client.end();
 * const report = recorder.read();
 */
export function createRecorder(
  options: {
    /** Use the client's clock to follow simulated time. */
    readonly clock?: Clock;
    /** Keep up to 512 rows, 32768 bytes at 40 bytes per slot and 60000 milliseconds by default. */
    readonly limits?: Partial<Limits>;
  } = {},
): Recorder {
  const { clock = defaults, limits = {} } = options;
  const { count = 512, bytes = 32768, ageMs = 60000 } = limits;
  if (![count, bytes, ageMs].every(positive) || bytes < 40)
    throw new RangeError(
      "The trace needs positive integer limits. Allow at least 40 bytes for one row.",
    );
  const capacity = Math.min(count, Math.floor(bytes / 40));
  // Charge 24 bytes of numbers and two references to names already owned by the client.
  // Only a read materializes row objects. No part of the original entry is retained by reference.
  const times = new Float64Array(capacity);
  const gaps = new Float64Array(capacity);
  const channels = new Uint32Array(capacity);
  const decisions = new Uint8Array(capacity);
  const names: (string | undefined)[] = [],
    events: (string | undefined)[] = [];
  let evicted = 0,
    total = 0,
    last = Math.floor(clock.now()),
    ms = 0;
  function discard() {
    const i = evicted++ % capacity;
    names[i] = events[i] = undefined;
  }
  function expire() {
    const now = Math.floor(clock.now());
    if (now < last) {
      while (evicted < total) discard();
    } else {
      ms += now - last;
      while (evicted < total && ms - times[evicted % capacity]! >= ageMs) discard();
    }
    last = now;
  }
  return {
    trace({ code, source, event, channel = 0, distance }) {
      const decision = codes.indexOf(code);
      if (
        decision < 0 ||
        typeof source !== "string" ||
        (event !== undefined && typeof event !== "string") ||
        !Number.isSafeInteger(channel) ||
        channel < 0 ||
        channel > 0xffff_ffff ||
        (distance !== undefined &&
          (code !== "gap" || !Number.isSafeInteger(distance) || distance < 0))
      )
        return;
      expire();
      if (total - evicted === capacity) discard();
      const i = total++ % capacity;
      times[i] = ms;
      decisions[i] = decision;
      names[i] = source;
      events[i] = event;
      channels[i] = channel;
      gaps[i] = distance ?? -1;
    },
    read() {
      expire();
      const rows: Row[] = [];
      for (let n = evicted + 1; n <= total; n++) {
        const i = (n - 1) % capacity;
        const event = events[i],
          channel = channels[i]!,
          distance = gaps[i]!;
        rows.push(
          Object.freeze({
            n,
            ms: times[i]!,
            code: codes[decisions[i]!]!,
            source: names[i]!,
            ...(event !== undefined && { event }),
            ...(channel && { channel }),
            ...(distance >= 0 && { distance }),
          }),
        );
      }
      return Object.freeze({ version: 1, evicted, rows: Object.freeze(rows) });
    },
  };
}
