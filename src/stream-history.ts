import { retention, type HistoryOptions, type ServerPosition } from "./server-history.js";
import type { Clock } from "./types.js";

/** Keep the exact JSON text that was committed, not a reference to a mutable object.
 * @example
 * const entry: StreamEntry = { event: "count", json: "12" };
 */
export interface StreamEntry {
  /** Use the event name supplied by the publisher. */
  readonly event: string;
  /** Store the encoded payload without the SSE fields or position. */
  readonly json: string;
}

/** Share one log across processes serving the same audience. Operations must be synchronous,
 * atomic and non-reentrant. Each append adds one to the sequence and commits immutable JSON.
 * Reset only by increasing the epoch. A head includes all commits before the call started.
 * Bound retained data and reads by count, bytes and age. If a cut has been trimmed or exceeds
 * the read budget, return `expired`, never a partial interval. Notify peers after committing.
 * @example
 * declare const store: StreamStore;
 * const feed = createStream<{ count: number }>({ history: store });
 */
export interface StreamStore {
  /** Read the current committed position, even when no entries remain. */
  readonly head: () => ServerPosition;
  /** Assign the next position and make the entry visible before returning it. Throw only if nothing was committed. */
  readonly append: (entry: StreamEntry) => ServerPosition;
  /** Return a stable copy in order, excluding after and including through. */
  readonly read: (
    after: ServerPosition,
    through: ServerPosition,
  ) => readonly StreamEntry[] | "expired";
}

/** Keep a bounded suffix. Without history, keep only the counter used for resume ids.
 * @example
 * declare const clock: Clock;
 * const store = streamHistory(clock, { epoch: 1, count: 16 });
 */
export function streamHistory(clock: Clock, options?: HistoryOptions): StreamStore {
  const log = retention(clock, options).createLog<StreamEntry>();
  const encoder = new TextEncoder();
  return {
    head: log.head,
    read: log.read,
    append(entry) {
      const size = options ? encoder.encode(entry.event + entry.json).length : 0;
      return log.append(entry.event, entry, size);
    },
  };
}
