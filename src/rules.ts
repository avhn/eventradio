import type { Probe, Report } from "./list.js";
import type { Settings } from "./time.js";
import type {
  Adapter,
  Checked,
  Decoder,
  Health,
  Keyed,
  Limits,
  Payload,
  Policy,
  Projection,
  Rule,
  Scope,
  Source,
  Stop,
  Valid,
} from "./types.js";

// Only input constraints admit another installation's projection. Checked and
// Payload require its type pair. The public Rule and Events stay narrow.
type InputRule =
  | Rule
  | (object & {
      /** A projection from another installation cannot contain a nested rule. */
      readonly rule?: never;
      /** A decoder must accept unknown input instead. */
      readonly call?: never;
    });
type InputEvents = Readonly<Record<string, InputRule | Keyed<never[], InputRule>>>;
export type { InputRule, InputEvents };

// A new writer belongs to one uninterrupted period of demand after a join.
export interface Writer extends Scope {
  /** Report a projection decision. Publication already records accept and current. */
  readonly trace?: Probe | undefined;
  readonly limits: Limits;
  // Include work retained by the projection in the same budget as the input queue.
  count: number;
  bytes: number;
  // A store discards superseded reads before checking the publication deadline.
  active(): boolean;
  live(): boolean;
  publish(state: unknown, freshness: Health["freshness"], change?: unknown): void;
  // A store commits its duplicate history immediately after live(), before calling listeners.
  commit?: Writer["publish"];
  // Count this input as lost without retiring the writer.
  problem(cause?: unknown): void;
  lost(code?: "adapter" | "decode" | "overflow" | "refused" | "recovery", cause?: unknown): void;
  run(step: Stop): void;
}

export interface Projector {
  // Only ordered rules define this getter. A released key can still have a position
  // that must not be accepted twice. A decode failure must restart these rules.
  readonly retain?: boolean;
  readonly limits?: Limits | undefined;
  // Return true to retain the head and its charge. Settle only after any nested deliveries.
  input(value: unknown, writer: Writer, bytes: number, until: number): void | true;
  drained?(writer: Writer): void;
  joined?(writer: Writer, invalidate: Stop, current: boolean): void;
  invalid?(denied: boolean): void;
  stop?(reason: "interrupt" | "loss" | "release" | "end"): void;
}

export interface Plan {
  decode: Decoder<unknown>;
  "eventradio.v1.project": (
    key: string | undefined,
    report: Report,
    event: string,
    policy: Settings,
    recover: (loss: boolean) => Stop,
  ) => Projector;
}

export function projection<T, S>(plan: Plan): Projection<T, S> {
  // The type witness is never read. Only the versioned factory can make a writer.
  return plan as unknown as Projection<T, S>;
}

/** Use this when each event replaces the entire value. The decoder rejects invalid input.
 * The optional predicate decides whether a decoded value is complete. A false result still
 * reaches listeners but marks the value stale.
 * @example
 * const temperature = latest((raw: unknown) => {
 *   if (typeof raw !== "number" || !Number.isFinite(raw))
 *     throw new TypeError("weather.temperature: Send a finite number.");
 *   return raw;
 * });
 */
export function latest<T>(
  decode: Decoder<T> & Valid<T>,
  current?: (value: Payload<Decoder<T>>) => boolean,
): Projection<Payload<Decoder<T>>, Payload<Decoder<T>>> {
  return projection({
    decode,
    "eventradio.v1.project": () => ({
      input(value, writer) {
        writer.publish(
          value,
          !current || current(value as Payload<Decoder<T>>) ? "current" : "stale",
          value,
        );
      },
    }),
  });
}

/** Give each key its own subscription. Without a key function, pass one string.
 * Lookups return the same channel while its subscription or keepMs hold lasts.
 * @example
 * const quotes = keyed(Number);
 * const levels = keyed(Number, (symbol: string, depth: number) => `${symbol}:${depth}`);
 */
export function keyed<D extends InputRule>(rule: D & Valid<Payload<D>>): Keyed<[string], D>;
export function keyed<D extends InputRule, A extends readonly unknown[]>(
  rule: D & Valid<Payload<D>>,
  key: (...args: A) => string,
): NoInfer<Keyed<A, D>>;
export function keyed(rule: InputRule, key: (...args: never[]) => string = (name: string) => name) {
  return { rule, key };
}

export interface Definition extends Source<InputEvents> {
  "eventradio.v1.adapter": Adapter;
  policy: Policy;
  localOnly?: string;
  claim?: (scope: Scope, label: string) => void;
}

/** Describe a source for a protocol of your own. No connection opens until someone listens.
 * @example
 * const meter = (adapter: Adapter) => source(adapter, { level: Number });
 */
export function source<const E extends InputEvents>(
  adapter: Adapter,
  events: Checked<E>,
  policy: Policy = {},
): Source<E> {
  const definition = { "eventradio.v1.source": events, "eventradio.v1.adapter": adapter, policy };
  return definition;
}
