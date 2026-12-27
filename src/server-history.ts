import { positive, whole } from "./time.js";
import type { Clock, Events, Payload } from "./types.js";

/** Identify one change in a channel or stream. Both numbers are nonnegative safe integers.
 * @example
 * const start: ServerPosition = { epoch: 3, seq: 0 };
 */
export interface ServerPosition {
  /** Increase the epoch whenever the numbering is reset. */
  readonly epoch: number;
  /** Start at zero and add one for each publication. */
  readonly seq: number;
}

/** Keep one bounded log per WebSocket channel or one for the entire SSE stream.
 * @example
 * const history: HistoryOptions = { epoch: 3, count: 64 };
 */
export interface HistoryOptions {
  /** Choose a greater epoch after losing the log, including on a restart. */
  readonly epoch: number;
  /** Keep up to this many changes per log, by default 256. */
  readonly count?: number;
  /** Keep up to this many UTF-8 bytes per log, by default 262144. Count the JSON and any
   * stored event names. A single change larger than this limit cannot be published. */
  readonly bytes?: number;
  /** Replay changes younger than this many milliseconds, by default 300000. */
  readonly ageMs?: number;
}

/** Infer what to publish from a client rule. With history the server supplies the position.
 * A plain payload type needs no conversion.
 * @example
 * type Amount = ServerData<() => { at: ServerPosition; data: number }, true>;
 */
export type ServerData<D, Numbered extends boolean = false> = D extends Events[string]
  ? Numbered extends true
    ? Payload<D> extends { readonly at: ServerPosition | number; readonly data: infer T }
      ? T
      : Payload<D>
    : Payload<D>
  : D;

export function natural(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

// Check the policy once, even if no channel has published yet.
export function retention(clock: Clock, options?: HistoryOptions) {
  const { epoch, count = 256, bytes = 262144, ageMs = 300000 } = options ?? { epoch: clock.now() };
  if (!natural(epoch)) throw new RangeError("history: Set epoch to zero or a positive integer.");
  whole("history", "count", count);
  whole("history", "bytes", bytes);
  whole("history", "ageMs", ageMs);
  const at = (seq: number) => ({ epoch, seq });

  function createLog<T>() {
    const rows: { value: T; bytes: number; until: number }[] = [];
    let seq = 0,
      used = 0;
    function trim(now: number) {
      while (rows.length && (rows.length > count || used > bytes || rows[0]!.until <= now))
        used -= rows.shift()!.bytes;
    }
    return {
      head: () => at(seq),
      append(event: string, value: T, size: number) {
        if (!positive(seq + 1) || size > bytes)
          throw new RangeError(`server.${event}: Raise history.bytes or publish fewer bytes.`);
        if (options) {
          const now = clock.now();
          const until = now + ageMs;
          // After a clock rollback a prefix cannot outlive its successor.
          for (let i = rows.length - 1; i >= 0 && rows[i]!.until > until; i--)
            rows[i]!.until = until;
          rows.push({ value, bytes: size, until });
          used += size;
          trim(now);
        }
        return at(++seq);
      },
      read(this: void, after: ServerPosition, through: ServerPosition, pageSize = count) {
        trim(clock.now());
        const base = seq - rows.length;
        if (
          after.epoch !== epoch ||
          through.epoch !== epoch ||
          after.seq < base ||
          through.seq < after.seq ||
          through.seq > seq
        )
          return "expired" as const;
        const items: T[] = [];
        for (let i = after.seq; i < through.seq && items.length < pageSize; i++)
          items.push(rows[i - base]!.value);
        return items;
      },
    };
  }
  return { at, bytes, createLog };
}
