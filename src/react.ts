"use client";
import { useEffect, useInsertionEffect, useMemo, useRef, useSyncExternalStore } from "react";
import { initial, observe } from "./binding.js";
import { identity } from "./channel.js";
import { sampled } from "./sampled.js";
import type { Channel, Connection, Health, Store } from "./types.js";

type Input<H> = H | null | undefined;
type ValueOptions = {
  /** Space display updates by this many milliseconds while sampling continues.
   * Resuming can show a pending value immediately. */
  readonly everyMs?: number;
};
const empty = { getSnapshot: () => undefined, subscribe: () => () => {} };

function useHandle<H extends object>(handle: Input<H>) {
  const { host = handle, event, key } = (handle && identity(handle)) ?? {};
  // The tuple, not the object that wraps it, identifies the channel.
  // oxlint-disable-next-line react-hooks/exhaustive-deps
  return useMemo(() => handle, [host, event, key]);
}

/** Listen for each new event without rendering the component again. You can write the handler
 * inline. It sees the latest committed props and state, without subscribing again.
 * An absent channel stops delivery.
 * @example
 * function Log({ price }: { price: Channel<number> }) {
 *   useEvent(price, n => console.log(n.toFixed(2)));
 *   return null;
 * }
 */
export function useEvent<T, S>(channel: Input<Channel<T, S>>, handle: (event: T) => void): void {
  const target = useHandle(channel);
  const committed = useRef<{ target: Channel<T, S>; handle: (event: T) => void } | null>(null);
  // A render can be abandoned. Publish only at commit, before a layout effect can send an
  // event. The previous listener may still be attached until React runs its cleanup.
  useInsertionEffect(() => {
    committed.current = target ? { target, handle } : null;
    return () => {
      committed.current = null;
    };
  }, [target, handle]);
  useEffect(
    () =>
      target?.on((event) => {
        const listener = committed.current;
        if (listener?.target === target) return listener.handle(event);
      }),
    [target],
  );
}

/** Watch a connection or a channel without opening it. The server and the first render during
 * hydration show an idle connection or an idle channel with unknown freshness.
 * An absent store gives undefined.
 * @example
 * function useFreshness(price: Channel<number>) {
 *   return useStatus(price.status).freshness;
 * }
 */
export function useStatus<T extends Connection | Health>(status: Store<T>): T;
export function useStatus<T extends Connection | Health>(status: Input<Store<T>>): T | undefined;
// Keep the present-store signature last for consumers using ReturnType.
export function useStatus<T extends Connection | Health>(status: Store<T>): T;
export function useStatus(status: Input<Store<Connection | Health>>) {
  const store = useHandle(status);
  return useSyncExternalStore(
    useSubscription(store, store),
    store?.getSnapshot ?? empty.getSnapshot,
    () => (store ? initial(store) : undefined),
  );
}

function useSubscription(handle: Input<object>, store: Input<Store<unknown>>) {
  return useMemo(
    () =>
      handle && store ? (notify: () => void) => observe(handle, store, notify) : empty.subscribe,
    [handle, store],
  );
}

// React can read a snapshot more than once. Even a selector that returns a new object has to
// give it the same result each time. Keep this cache local to the reader and its selector.
function reader<S, R>(select: (state: S | undefined) => R) {
  let initialized = false;
  let previous: S | undefined;
  let result: R;
  return (state: S | undefined) => {
    if (!initialized || !Object.is(previous, state)) {
      result = select(state);
      previous = state;
      initialized = true;
    }
    return result;
  };
}

/** Subscribe to the latest value. The value is undefined while the channel is
 * absent and until its first publication.
 * An ordered channel can publish from a seed or snapshot without delivering an event.
 * On the server and during the first render of hydration, the hook reads undefined instead.
 * If you pass a selector, it receives undefined on those renders and can return a fallback.
 *
 * Pass a selector to read just the part you need. React compares results with `Object.is`, so
 * return a primitive or an object that keeps its identity. Sampling slows only this reader,
 * not event handlers. Freshness describes the newest value of the channel, and a sampled value
 * can be older even when freshness is current.
 * @example
 * function usePrice(price: Channel<number>) {
 *   return useValue(price);
 * }
 * @example
 * function useLast(quote: Channel<{ last: number }>) {
 *   return useValue(quote, value => value?.last, { everyMs: 200 });
 * }
 * @example
 * const useSample = (channel: Channel<number>) => useValue(channel, { everyMs: 200 });
 */
export function useValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
): R;
// A selector can have its own everyMs property. Keep the original overloads last for Parameters.
export function useValue<T, S>(
  channel: Input<Channel<T, S>>,
  options: ValueOptions & { readonly call?: never },
): S | undefined;
export function useValue<T, S>(channel: Input<Channel<T, S>>): S | undefined;
export function useValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
  options?: ValueOptions,
): R;
export function useValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select?: ((state: S | undefined) => R) | ValueOptions,
  options?: ValueOptions,
): S | R | undefined {
  if (typeof select !== "function") {
    options = select ?? options;
    select = undefined;
  }
  const everyMs = options?.everyMs;
  const target = useHandle(channel);
  const store = useMemo(
    () => (!target ? empty : everyMs === undefined ? target.value : sampled(target, everyMs)),
    [target, everyMs],
  );
  const [read, server] = useMemo(() => {
    if (!select) return [store.getSnapshot, () => undefined] as const;
    const pick = reader(select);
    return [() => pick(store.getSnapshot()), () => pick(undefined)] as const;
  }, [store, select]);
  return useSyncExternalStore<S | R | undefined>(useSubscription(target, store), read, server);
}
