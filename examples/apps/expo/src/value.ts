/** A value that a screen can watch. It works with useSyncExternalStore. */
export function value<T>(initial: T) {
  let current = initial;
  const listeners = new Set<() => void>();
  return {
    get: () => current,
    set(next: T) {
      if (Object.is(next, current)) return;
      current = next;
      for (const notify of listeners) notify();
    },
    subscribe(notify: () => void) {
      listeners.add(notify);
      return () => void listeners.delete(notify);
    },
  };
}

export type Value<T> = ReturnType<typeof value<T>>;
export type Watched<T> = Pick<Value<T>, "get" | "subscribe">;
