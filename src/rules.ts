import type {
  Adapter,
  Checked,
  Decoder,
  Events,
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

// A new writer belongs to one uninterrupted period of demand after a join.
export interface Writer extends Scope {
  readonly limits: Limits;
  live(): boolean;
  publish(state: unknown, freshness: Health["freshness"], change?: unknown): void;
  lost: Stop;
  reserve(bytes: number): Stop | undefined;
  run(step: Stop): void;
}

export interface Projector {
  input(value: unknown, writer: Writer): void;
  joined?(writer: Writer): void;
  stop?(reason: "interrupt" | "loss" | "release" | "end"): void;
}

export interface Plan {
  decode: Decoder<unknown>;
  "eventradio.v1.project": (key?: string) => Projector;
}

export function projection<T, S>(plan: Plan): Projection<T, S> {
  // The type witness is never read. Only the versioned factory can make a writer.
  return plan as unknown as Projection<T, S>;
}

/** Use this when each event replaces the entire value. A failed check marks it stale.
 * @example
 * const temperature = latest(Number, n => Number.isFinite(n));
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
 * @example
 * const quotes = keyed(Number);
 * const levels = keyed(Number, (symbol: string, depth: number) => `${symbol}:${depth}`);
 */
export function keyed<D extends Rule>(rule: D & Valid<Payload<D>>): Keyed<[string], D>;
export function keyed<D extends Rule, A extends readonly unknown[]>(
  rule: D & Valid<Payload<D>>,
  key: (...args: A) => string,
): NoInfer<Keyed<A, D>>;
export function keyed(rule: Rule, key: (...args: never[]) => string = (name: string) => name) {
  return { rule, key };
}

export interface Definition extends Source<Events> {
  "eventradio.v1.adapter": Adapter;
  policy: Policy;
  claim?: (scope: Scope, label: string) => void;
}

/** Describe a source for a protocol of your own. No connection opens until someone listens.
 * @example
 * const meter = (adapter: Adapter) => source(adapter, { level: Number });
 */
export function source<const E extends Events>(
  adapter: Adapter,
  events: Checked<E>,
  policy: Policy = {},
): Source<E> {
  const definition = { "eventradio.v1.source": events, "eventradio.v1.adapter": adapter, policy };
  return definition;
}
