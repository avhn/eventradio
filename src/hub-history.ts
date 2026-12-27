import { address, bytes, encode, fits, record } from "./hub-wire.js";
import { noop, thenable } from "./list.js";
import { natural, retention, type HistoryOptions, type ServerPosition } from "./server-history.js";
import { whole } from "./time.js";
import type { Clock } from "./types.js";

/** Give the reader a snapshot, a page of changes or an explicit loss of history.
 * @example
 * const empty: HubReply = { at: { epoch: 3, seq: 0 }, state: null };
 */
export type HubReply =
  | "expired"
  | "refused"
  | {
      /** This is the position of the whole state. */
      readonly at: ServerPosition;
      /** This value includes every event up to and including that position. */
      readonly state: unknown;
    }
  | {
      /** Keep the head from the first page even if new events arrive. */
      readonly head: ServerPosition;
      /** This is the last position covered by this page. */
      readonly end: ServerPosition;
      /** Supply a continuation only when the end is below the head. */
      readonly next?: string;
      /** Send the same changes as the live channel, in order. */
      readonly items: readonly {
        /** This is the position assigned at publication. */
        readonly at: ServerPosition;
        /** This is the original JSON value. */
        readonly data: unknown;
      }[];
    };

/** Share one authority across processes. Partition by audience, event and canonical key.
 * Atomically assign the next dense position, save immutable JSON and update the snapshot.
 * Never reuse a position. A read must cover commits up to its start. Pin the first head and
 * return a bounded, contiguous page after the cursor through that head, or "expired" if any
 * part is missing. Limit storage and work, honor cancellation and reject transient errors.
 * @example
 * const latestPrice = (store: HubStore, signal: AbortSignal) => store.read("quote", "NOVA", signal);
 */
export interface HubStore {
  /** Commit before returning the position. The value is already serialized. */
  readonly append: (
    event: string,
    key: string | undefined,
    json: string,
  ) => ServerPosition | Promise<ServerPosition>;
  /** Return a snapshot without a cursor. Otherwise read a page, respecting the pinned head. */
  readonly read: (
    event: string,
    key: string | undefined,
    signal: AbortSignal,
    after?: ServerPosition,
    head?: ServerPosition,
    next?: string,
  ) => HubReply | Promise<HubReply>;
}

/** Keep a bounded log per channel in this process. Readers never create channels.
 * @example
 * const history: HubMemory = { epoch: 3, count: 128, pageSize: 32 };
 */
export interface HubMemory extends HistoryOptions {
  /** Keep this many distinct channels, by default 1024. Further publications to new channels fail. */
  readonly channels?: number;
  /** Read at most this many changes per page, by default 64. */
  readonly pageSize?: number;
  /** Start each channel with this JSON value, by default null. Snapshots do not expire.
   * Each snapshot has the same byte limit as its log. */
  readonly initial?: unknown;
  /** Compute a complete snapshot synchronously. Without a reducer each event replaces the state. */
  readonly reduce?: (
    state: unknown,
    data: unknown,
    event: string,
    key: string | undefined,
  ) => unknown;
}

export function position(value: unknown): value is ServerPosition {
  return (
    record(value) && natural(value.epoch) && natural(value.seq) && Object.keys(value).length === 2
  );
}

export function memory(options: HubMemory, clock: Clock): HubStore {
  const { channels = 1024, pageSize = 64, reduce } = options;
  const { at, bytes: limit, createLog } = retention(clock, options);
  const initial = encode("history", options.initial ?? null);
  whole("history", "channels", channels);
  whole("history", "pageSize", pageSize);
  if (!fits(initial, limit))
    throw new RangeError("history: Raise bytes or use a smaller initial state.");
  const empty = { changes: createLog<string>(), state: initial };
  const logs = new Map<string, typeof empty>();
  return {
    append(event, key, json) {
      const name = address(event, key);
      const length = bytes(json);
      // A reducer can publish to this or another channel. Check capacity on both sides.
      function current() {
        const log = logs.get(name);
        if (!log && logs.size >= channels)
          throw new RangeError(`server.${event}: Raise history.channels or use fewer keys.`);
        if (length > limit)
          throw new RangeError(`server.${event}: Raise history.bytes or publish fewer bytes.`);
        return log;
      }
      const existing = current();
      let state = json;
      if (reduce) {
        const value = reduce(JSON.parse(existing?.state ?? initial), JSON.parse(json), event, key);
        if (thenable(value)) {
          void Promise.resolve(value).catch(noop);
          throw new TypeError(`server.${event}: Use a synchronous reducer.`);
        }
        state = encode(event, value);
        if (!fits(state, limit))
          throw new RangeError(
            `server.${event}: Raise history.bytes or reduce to a smaller state.`,
          );
        if (current() !== existing)
          throw new RangeError(`server.${event}: Publish outside the reducer.`);
      }
      const changes = existing?.changes ?? createLog<string>();
      const position = changes.append(event, json, length);
      // Replacing the pair lets an outer reducer detect a nested publication.
      logs.set(name, { changes, state });
      return position;
    },
    read(event, key, _signal, after, head, next) {
      const { changes, state } = logs.get(address(event, key)) ?? empty;
      if (!after) return { at: changes.head(), state: JSON.parse(state) };
      if (head && next !== String(after.seq)) return "expired";
      const cut = head ?? changes.head();
      const rows = changes.read(after, cut, pageSize);
      if (rows === "expired") return rows;
      let end = after.seq;
      const items = rows.map((json) => ({ at: at(++end), data: JSON.parse(json) as unknown }));
      return { head: cut, end: at(end), ...(end < cut.seq && { next: String(end) }), items };
    },
  };
}

function cursor(text: string | null) {
  if (text === null) return;
  const value: unknown = JSON.parse(text);
  return natural(value) ? { epoch: 0, seq: value } : position(value) ? value : null;
}

export function query(request: Request, limit: number) {
  if (request.method !== "GET" || !fits(request.url, limit)) return;
  try {
    const params = new URL(request.url).searchParams;
    const event = params.get("event");
    const key = params.get("key") ?? undefined;
    const after = cursor(params.get("after"));
    const head = cursor(params.get("head"));
    const next = params.get("next") ?? undefined;
    if (
      !event ||
      after === null ||
      head === null ||
      next === "" ||
      !!head !== !!next ||
      (head && !after)
    )
      return;
    const expected = (key === undefined ? 1 : 2) + (head ? 3 : after ? 1 : 0);
    if (params.size === expected) return { event, key, after, head, next };
  } catch {
    // Never include a malformed URL or cursor in the response.
  }
}
