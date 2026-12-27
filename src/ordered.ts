import { attach } from "./recovery.js";
import { check, compare } from "./position.js";
import { projection } from "./rules.js";
import { whole } from "./time.js";
import type { Decoder, Limits, Projection, Safe, Scope, Valid } from "./types.js";

/** Use nonnegative safe integers. A number is a sequence in epoch zero.
 * Increase the epoch when the server starts numbering from scratch. In linked mode a
 * reset can start with a snapshot at sequence zero, but the first change must name
 * an earlier position in the new epoch.
 * @example
 * const start: Position = { epoch: 3, seq: 41 };
 */
export type Position =
  | number
  | {
      /** This number increases on each reset. */
      readonly epoch: number;
      /** This number identifies one change in that epoch. */
      readonly seq: number;
    };

/** Save and restore the position and the state together.
 * @example
 * const saved: Snapshot<number> = { at: 41, state: 100 };
 */
export interface Snapshot<S> {
  /** The state includes every change up to this position. */
  readonly at: Position;
  /** Treat this value as immutable. */
  readonly state: S;
}

/** Each request has its own abort signal. Read credentials again for each one.
 * @example
 * const cancelled = (request: Recovery) => request.signal.aborted;
 */
export interface Recovery extends Scope {
  /** This is the channel key, or undefined for an event without keys. */
  readonly key: string | undefined;
  /** Start after the last accepted position, if there is one. */
  readonly after: Position | undefined;
  /** This is the highest position known when the request starts. */
  readonly through: Position | undefined;
  /** Keep the response within these bounds while reading it. */
  readonly limits: Limits;
  /** Continue to the head of the first page, not a newer one. */
  readonly head: Position | undefined;
  /** Pass this token back to the server for the next page. */
  readonly next: string | undefined;
}

/** Return expired when history no longer reaches back far enough.
 * Return refused only for a permanent denial. Throw to try the same page again.
 * @example
 * const reply: Replay = { head: 43, end: 42, next: "second", items: [42] };
 */
export type Replay =
  | "expired"
  | "refused"
  | {
      /** Every page of this reply must name the same head. */
      readonly head: Position;
      /** Include every change after the requested position up to and including this one. */
      readonly end: Position;
      /** Supply a nonempty token only when more pages follow. */
      readonly next?: string;
      /** These are raw changes. The live decoder checks each of them. */
      readonly items: readonly unknown[];
    };

/** Describe one sequence per channel. The subscription must cover new changes before
 * the server reads the snapshot or the first page of history. Put an inline decoder before
 * previous and position so TypeScript can infer the change type, or type its input as unknown.
 * Put readSnapshot before apply to infer the state type.
 * @example
 * const visits = ordered({
 *   mode: "linked",
 *   decode: raw => {
 *     if (typeof raw !== "number") throw new Error("gate.visit: Send a visit number.");
 *     return { seq: raw, after: raw - 1 };
 *   },
 *   previous: change => ({ epoch: 1, seq: change.after }),
 *   position: change => ({ epoch: 1, seq: change.seq }),
 *   snapshot: () => Promise.resolve(0),
 *   readSnapshot: raw => ({ at: { epoch: 1, seq: Number(raw) }, state: Number(raw) }),
 *   apply: total => total + 1,
 * });
 */
export type Order<T, S> = (
  | {
      /** Each number follows the previous one by exactly one. */
      readonly mode: "dense";
    }
  | {
      /** Numbers may skip ahead, but each event names its predecessor. */
      readonly mode: "linked";
      /** Return the actual predecessor. It must be strictly earlier and in the same epoch. */
      readonly previous: (event: Safe<T>) => Position;
    }
) & {
  /** Check a live or replayed change synchronously. */
  readonly decode: Decoder<T> & Valid<T>;
  /** Return the number the server assigned to this event. */
  readonly position: (event: Safe<T>) => Position;
  /** Estimate the size of a decoded change in bytes if it expands during decoding. */
  readonly bytes?: (event: Safe<T>) => number;
  /** Fetch a complete value. Return refused only for permanent denial. */
  readonly snapshot: (request: Recovery) => Promise<unknown>;
  /** Validate the raw response and return the position with its state. */
  readonly readSnapshot: Decoder<Snapshot<S>> & Valid<S>;
  /** Return a new state synchronously without changing either argument. */
  readonly apply: (state: NoInfer<Safe<S>>, event: Safe<T>) => NoInfer<S>;
  /** Fetch one page of changes. Without history, a gap requests a snapshot.
   * If 256 pages do not close all known gaps, the channel backs off and requests a snapshot. */
  readonly replay?: (request: Recovery) => Promise<Replay>;
  /** Restore a validated pair for this login and key. It stays stale until checked. */
  readonly seed?: (key: string | undefined) => Snapshot<NoInfer<S>> | undefined;
  /** Override some or all of the source limits for this channel, including pending recovery
   * work. */
  readonly limits?: Partial<Limits>;
};

/** Share one ordered stream across listeners. Dense and linked streams publish changes
 * to handlers and a position with state to the value store. For inline inference, put decode
 * before previous and position, and readSnapshot before apply. Increasing streams only drop
 * old or repeated events.
 * @example
 * const changes = ordered({
 *   mode: "dense", decode: Number, position: n => n,
 *   snapshot: () => Promise.resolve(0),
 *   readSnapshot: raw => ({ at: Number(raw), state: Number(raw) }),
 *   apply: total => total + 1,
 * });
 * @example
 * const samples = ordered({ mode: "increasing", decode: Number, position: n => n });
 */
export function ordered<T, S>(options: Order<T, S>): Projection<Safe<T>, Snapshot<Safe<S>>>;
export function ordered<T>(options: {
  /** Numbers only grow. They cannot prove a complete history. */
  readonly mode: "increasing";
  /** Check one event synchronously. */
  readonly decode: Decoder<T> & Valid<T>;
  /** Return the position of this event. */
  readonly position: (event: Safe<T>) => Position;
}): Projection<Safe<T>, Safe<T>>;
export function ordered<T, S>(
  options:
    | Order<T, S>
    | {
        mode: "increasing";
        decode: Decoder<T>;
        position: (event: Safe<T>) => Position;
      },
) {
  const mode = options?.mode;
  if (mode !== "dense" && mode !== "linked" && mode !== "increasing")
    throw new TypeError("Ordered events: Choose dense, linked or increasing mode.");
  function callback(name: string) {
    const fields: Record<string, unknown> = options;
    if (typeof fields[name] !== "function")
      throw new TypeError(`Ordered events: Use a function for ${name}.`);
  }
  let limits: Partial<Record<keyof Limits, number>> | undefined;
  callback("decode");
  callback("position");
  if (mode !== "increasing") {
    if (mode === "linked") callback("previous");
    callback("snapshot");
    callback("readSnapshot");
    callback("apply");
    for (const name of ["bytes", "seed", "replay"] as const)
      if (options[name] !== undefined) callback(name);
    const configured = options.limits;
    if (configured) {
      limits = {};
      for (const name of ["count", "bytes", "ageMs"] as const) {
        const value = configured[name];
        if (value === undefined) continue;
        whole("ordered", `limits.${name}`, value);
        limits[name] = value;
      }
    }
  }
  return projection({
    decode: options.decode,
    "eventradio.v1.project"(key, report, event, policy, recover) {
      if (options.mode !== "increasing")
        return attach(
          options,
          key,
          (cause) => report("recovery", event, cause),
          policy,
          recover,
          limits,
        );
      let floor: Position | undefined;
      return {
        get retain() {
          return floor !== undefined;
        },
        input(value, writer) {
          const at = check(options.position(value as T));
          if (!writer.live()) return;
          if (floor !== undefined && compare(at, floor) <= 0) return writer.trace?.("duplicate");
          floor = at;
          writer.publish(value, "unknown", value);
        },
        stop(reason) {
          if (reason === "end") floor = undefined;
        },
      };
    },
  });
}
