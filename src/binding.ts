import { identity, idle } from "./channel.js";
import { disconnected } from "./source.js";
import type { Connection, Health, Stop, Store } from "./types.js";

/** Compare the source, event and key rather than the wrappers created during rendering.
 * @example
 * const unchanged = same(price("A"), price("A"));
 */
export function same(a: object | null | undefined, b: object | null | undefined) {
  if (a === b) return true;
  const left = a && identity(a);
  const right = b && identity(b);
  return (
    !!left &&
    !!right &&
    left.host === right.host &&
    left.event === right.event &&
    left.key === right.key
  );
}

/** Read the idle status used for server rendering and hydration.
 * @example
 * const status = initial(price.status);
 */
export function initial(store: Store<Health | Connection>) {
  return "freshness" in store.getSnapshot() ? idle : disconnected;
}

/** Observe a store until cleanup, including the session ending without a final notification.
 * @example
 * const stop = observe(price, price.value, refresh);
 */
export function observe(handle: object, store: Store<unknown>, notify: Stop): Stop {
  const stop = store.subscribe(notify);
  const signal = identity(handle)?.host.scope.signal;
  if (!signal?.aborted) signal?.addEventListener("abort", notify, { once: true });
  return () => {
    signal?.removeEventListener("abort", notify);
    stop();
  };
}
