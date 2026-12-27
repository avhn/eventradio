import { asynchronous, asyncResult, noop, type Report } from "./list.js";
import { projection, source, type Projector, type Writer } from "./rules.js";
import { positive, size } from "./time.js";
import type { Decoder, Payload, Policy, Projection, Source, Stop, Store, Valid } from "./types.js";

type StoreOptions<R, T> = Pick<Policy, "keepMs" | "limits" | "retryMinMs" | "retryMaxMs"> & {
  /** Check or transform each snapshot synchronously. By default the snapshot is the value. */
  readonly decode?: (snapshot: R) => T;
  /** Return true for a complete, healthy value. False means stale. Omit for unknown freshness. */
  readonly current?: (value: Payload<Decoder<NoInfer<T>>>) => boolean;
  /** Estimate the size of a snapshot in bytes before decoding it. */
  readonly bytes?: (snapshot: R) => number;
};

type Transform<R, T> = StoreOptions<R, T> & {
  /** Supply a decoder when the published value differs from the snapshot. */
  readonly decode: ((snapshot: R) => T) & Valid<T>;
};

type NamedStore<R, N extends string> = {
  /** Read the latest immutable snapshot. */
  readonly getSnapshot: () => R;
  /** Attach to one named event and return its cleanup. */
  readonly on: (name: N, notify: Stop) => Stop;
};

type Signals<N extends string> = {
  /** Listen for all these events, including changes to health alone. */
  readonly events: readonly [N, ...N[]];
};

type StoreSource<T> = Source<{
  /** Listen for new values. A later listener does not receive the first snapshot again. */
  readonly update: Projection<Payload<Decoder<T>>, Payload<Decoder<T>>>;
}>;

type Input<R, N extends string> = Pick<Store<R>, "getSnapshot"> & {
  subscribe?: Store<R>["subscribe"];
  on?: (name: N, notify: Stop) => Stop;
};

/** Borrow a store without starting or stopping it. The first subscription can publish a snapshot
 * before it returns. Subscribe, then read update.value.getSnapshot() for the latest value.
 * For a store with named events, include every signal that can change the value or its health.
 * Each subscription must return a function that removes that listener.
 * Put an inline decode before current. If current comes first, type the input of decode
 * or pass a separately typed decoder.
 * @example
 * const battery = (device: Store<number>) => fromStore(device);
 * @example
 * const feed = fromStore({ getSnapshot: () => 12, on: (name: string, notify: Stop) => () => {} },
 *   { events: ["change", "status"], current: n => n >= 0 });
 */
export function fromStore<R, T>(
  store: Store<R> & Valid<R>,
  options: Transform<R, T>,
): StoreSource<T>;
export function fromStore<R>(
  store: Store<R> & Valid<R>,
  options?: StoreOptions<R, R> & { readonly decode?: never },
): StoreSource<R>;
export function fromStore<R, N extends string, T>(
  store: NamedStore<R, N> & Valid<R>,
  options: Transform<R, T> & Signals<N>,
): StoreSource<T>;
export function fromStore<R, N extends string>(
  store: NamedStore<R, N> & Valid<R>,
  options: StoreOptions<R, R> & Signals<N> & { readonly decode?: never },
): StoreSource<R>;
export function fromStore<R, T, N extends string>(
  store: Input<R, N>,
  options: StoreOptions<R, T> & { events?: readonly N[] } = {},
): StoreSource<unknown> {
  const update = projection({
    decode: noop,
    "eventradio.v1.project": (_, report) => watch(store, options, report),
  });
  return source(
    {
      owner: "borrowed",
      create: () => (attempt) => ({
        start() {
          attempt.ready((sink) => {
            sink.joined();
            return noop;
          });
        },
        stop: noop,
      }),
    },
    { update },
    options,
  );
}

// A lease can outlive demand. Keep the attachment, but only a fresh writer may read again.
function watch<R, T, N extends string>(
  store: Input<R, N>,
  { events, bytes = size, decode, current }: StoreOptions<R, T> & { events?: readonly N[] },
  report: Report,
): Projector {
  let writer: Writer | undefined, stops: Stop[] | undefined;
  let version = 0,
    accepted = -1,
    pending = false,
    rejected = false,
    attaching = false;
  let previous: unknown;
  function schedule() {
    if (writer && !attaching && !pending && version !== accepted && !writer.signal.aborted) {
      pending = true;
      writer.run(sample);
    }
  }
  function sample() {
    const work = writer!;
    const revision = version;
    const live = () => work.active() && revision === version;
    try {
      const snapshot = store.getSnapshot();
      if (!live()) return;
      const charge = bytes(snapshot);
      if (!live()) return;
      if (!positive(charge) || charge > work.limits.bytes) return work.lost("overflow");
      let value: R | T | undefined, cause: unknown;
      try {
        value = decode ? decode(snapshot) : snapshot;
      } catch (error) {
        cause = error;
      }
      if (asyncResult(value, decode)) {
        if (live()) work.lost("decode", asynchronous);
        return;
      }
      if (!live()) return;
      if (value === undefined) {
        // Wait for another notification, not another read of this rejected revision.
        accepted = revision;
        rejected = true;
        return work.problem(cause);
      }
      const health = !current
        ? "unknown"
        : current(value as Payload<Decoder<T>>) === true
          ? "current"
          : "stale";
      // Discard a superseded read before checking its age. The check can itself run callbacks.
      if (!live() || !work.live() || revision !== version) return;
      const change = Object.is(previous, value) ? undefined : value;
      accepted = revision;
      rejected = false;
      previous = value;
      // Older clients only supply publish, which reads the clock again.
      (work.commit ?? work.publish)(value, health, change);
      if (change === undefined) work.trace?.("duplicate");
    } catch (cause) {
      if (live()) work.lost("decode", cause);
    } finally {
      if (work === writer) {
        pending = false;
        schedule();
      }
    }
  }
  function detach(stop: Stop) {
    try {
      stop();
    } catch (cause) {
      report("adapter", "update", cause);
    }
  }
  return {
    input: noop,
    joined(next, invalidate) {
      writer = next;
      pending = false;
      // A new subscription may read a rejected revision once more.
      if (rejected) accepted = -1;
      rejected = false;
      if (!stops) {
        const lease: Stop[] = [];
        stops = lease;
        attaching = true;
        function notify() {
          if (stops !== lease) return;
          version++;
          invalidate();
          schedule();
        }
        function add(stop: Stop) {
          if (stops === lease) lease.push(stop);
          else detach(stop);
        }
        try {
          if (!events) add(store.subscribe!(notify));
          else
            for (const event of events) {
              add(store.on!(event, notify));
              if (stops !== lease) break;
            }
        } catch (cause) {
          if (stops === lease) {
            // A stop during attachment can leave the lease held but its writer retired.
            if (writer.signal.aborted) {
              stops = undefined;
              lease.forEach(detach);
            } else writer.lost("adapter", cause);
          }
        }
        attaching = false;
      }
      schedule();
    },
    stop(reason) {
      if (reason === "interrupt") return;
      const old = stops;
      stops = writer = undefined;
      if (reason !== "loss") previous = undefined;
      accepted = -1;
      old?.forEach(detach);
    },
  };
}
