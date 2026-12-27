import { createEffect, createMemo, createSignal, onCleanup, untrack } from "solid-js";
import { identity } from "./channel.js";
import { sampled } from "./sampled.js";
import { initial } from "./binding.js";
import type { Channel, Connection, Health, Stop, Store } from "./types.js";

type Input<H> = H | null | undefined | (() => H | null | undefined);
type ValueOptions = {
  /** Show the newest value at most once per interval, in milliseconds. */
  readonly everyMs?: number;
};

// Solid 1 takes memo options after an initial value. Solid 2 takes just the options.
function memo<T>(read: () => T, equals: (a: T, b: T) => boolean): () => T {
  const options = { equals };
  const compute: (read: () => T, initial: typeof options, legacy: typeof options) => () => T =
    createMemo;
  return compute(read, options, options);
}

// Solid 2 would await a promise or consume an async iterable returned by a memo.
function boxed<T>(read: () => T) {
  const box = memo(
    () => [read()] as const,
    (a, b) => Object.is(a[0], b[0]),
  );
  return () => box()[0];
}

function target<H extends object>(input: Input<H>) {
  return memo(
    () => {
      const handle = typeof input === "function" ? input() : input;
      if (!handle) return;
      // A store can wrap a handle or reconcile a different login into the same proxy.
      // The session's job set and the source name identify the source without its proxy.
      const meta = identity(handle);
      return [
        handle,
        meta?.host.run.jobs,
        meta ? JSON.stringify([meta.host.name, meta.event, meta.key]) : handle,
      ] as const;
    },
    (a, b) => a?.[1] === b?.[1] && a?.[2] === b?.[2],
  );
}

function listen<H>(read: () => H, start: (handle: H, attached: () => boolean) => Stop | void) {
  let stop: Stop | void;
  let live = true;
  let revision = 0;
  function detach() {
    revision++;
    const release = stop;
    stop = undefined;
    release?.();
  }
  onCleanup(() => {
    live = false;
    detach();
  });
  function attach(handle: H) {
    // Either releasing or acquiring can call a status listener that disposes this owner.
    detach();
    if (!live) return;
    const ticket = revision;
    const release = start(handle, () => ticket === revision);
    if (ticket === revision) stop = release;
    else release?.();
  }
  // Solid 2 calls attach after commit. Solid 1 passes it as the initial value of
  // a single-phase effect. Return it there to keep the same rule on each rerun.
  createEffect<H>(
    (previous) => {
      const handle = read();
      if (previous !== attach) return handle;
      untrack(() => attach(handle));
      return previous;
    },
    attach,
    { ssrSource: "client" },
  );
}

// A single commit can change both the value and its freshness. Wake all readers of
// this key together, even when Solid runs effects between two store notifications.
function pulse() {
  return createSignal(undefined, { equals: false });
}
type Pulse = ReturnType<typeof pulse>;
type Key = [...Pulse, count: number];
const readers = new WeakMap<object, [keys: Map<string | object, Key>, reset: Pulse]>();

function observe<H extends object, T>(
  input: Input<H>,
  storeOf: (handle: H) => Store<T>,
  initial?: (handle: H) => T,
  sample?: (handle: H) => Store<T>,
) {
  const current = target(input);
  type Candidate = ReturnType<typeof current>;
  function snapshot(item: Candidate) {
    return item && storeOf(item[0]).getSnapshot();
  }
  const [active, setActive] = createSignal<[typeof snapshot]>([
    (item) => item && initial?.(item[0]),
  ]);
  listen(current, (item) => {
    if (!item) {
      setActive([snapshot]);
      return;
    }
    const [handle, jobs, name] = item;
    const { getSnapshot, subscribe } = (sample ?? storeOf)(handle);
    let previous: T | undefined;
    let notify: Stop | undefined;
    const stop = subscribe(() => {
      if (!notify) return;
      const next = getSnapshot();
      if (Object.is(previous, next)) return;
      // Source breaks commit all snapshots before notifying their readers.
      if (next === undefined || (initial && (next as Health).phase !== "active")) wake();
      else notify();
    });
    // A synchronous join can itself mount another reader of this key.
    const scope = jobs ?? handle;
    let group = readers.get(scope);
    if (!group) readers.set(scope, (group = [new Map(), pulse()]));
    const [keys, [trackReset, wake]] = group;
    // One job per session also covers logout, which sends no final notification.
    jobs?.add(wake);
    const key: Key = keys.get(name) ?? [...pulse(), 0];
    notify = key[1];
    keys.set(name, key);
    key[2]++;
    setActive([
      (candidate) => {
        trackReset();
        key[0]();
        const next = getSnapshot();
        if (candidate === item) return (previous = next);
        // Solid 1 can defer a signal write made inside a transition callback.
        if (!Object.is(previous, next)) queueMicrotask(wake);
        previous = next;
        return snapshot(candidate);
      },
    ]);
    return () => {
      notify = undefined;
      if (!--key[2]) keys.delete(name);
      if (!keys.size) jobs?.delete(wake);
      stop();
    };
  });
  return boxed(() => {
    // A pending transition still needs the committed dependency, even if the next
    // channel is absent. Only acquire the new key when the effect commits.
    return active()[0](current());
  });
}

/** Run a handler for each new event. Pass a channel or an accessor that can return null or
 * undefined to stop listening. Solid stops the listener when the owner is disposed.
 *
 * Events arrive before Solid updates the view. If the handler needs the state for this event,
 * read `channel.value.getSnapshot()` rather than the displayed value.
 * @example
 * function logPrices(price: Channel<number>) {
 *   createEvent(price, n => console.log(n.toFixed(2)));
 * }
 */
export function createEvent<T, S>(channel: Input<Channel<T, S>>, handle: (event: T) => void): void {
  // The input may already show a speculative key. Only detach at commit.
  listen(target(channel), (item, attached) =>
    item?.[0].on((event) => attached() && untrack(() => handle(event))),
  );
}

/** Watch a connection or a channel without opening it. The accessor reads idle on the server
 * and before hydration. It returns undefined while the status store is absent.
 * @example
 * function createFreshness(price: Channel<number>) {
 *   const health = createStatus(() => price.status);
 *   return () => health().freshness;
 * }
 */
export function createStatus<T extends Connection | Health>(
  status: Store<T> | (() => Store<T>),
): () => T;
export function createStatus<T extends Connection | Health>(
  status: Input<Store<T>>,
): () => T | undefined;
export function createStatus(status: Input<Store<Connection | Health>>) {
  return observe(status, (store) => store, initial);
}

/** Read the latest value in a Solid component or inside createRoot(). The accessor starts
 * with undefined on the server and during hydration. Pass an accessor to switch channels or return null or undefined
 * to clear the value and stop listening.
 *
 * A selector tracks Solid signals and notifies readers only when its result changes by
 * `Object.is`. Sampling slows only this reader. The channel's freshness can describe a newer
 * value than the sample. A freshness of current does not mean the sample is the latest value.
 * @example
 * function createPrice(price: Channel<number>) {
 *   return createValue(price);
 * }
 * @example
 * function createLast(quote: () => Channel<{ last: number }> | undefined) {
 *   return createValue(quote, value => value?.last, { everyMs: 200 });
 * }
 * @example
 * const createSample = (channel: Channel<number>) => createValue(channel, { everyMs: 200 });
 */
export function createValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
): () => R;
// A selector can have its own everyMs property. Keep the original overloads last for Parameters.
export function createValue<T, S>(
  channel: Input<Channel<T, S>>,
  options: ValueOptions & { readonly call?: never },
): () => S | undefined;
export function createValue<T, S>(channel: Input<Channel<T, S>>): () => S | undefined;
export function createValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
  options?: ValueOptions,
): () => R;
export function createValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select?: ((state: S | undefined) => R) | ValueOptions,
  options?: ValueOptions,
) {
  if (typeof select !== "function") {
    options = select ?? options;
    select = undefined;
  }
  const everyMs = options?.everyMs;
  const value = observe(
    channel,
    (item) => item.value,
    undefined,
    everyMs === undefined ? undefined : (item) => sampled(item, everyMs),
  );
  return select ? boxed(() => select(value())) : value;
}
