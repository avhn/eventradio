import * as svelte from "svelte";
import * as stores from "svelte/store";
import { initial, observe, same } from "./binding.js";
import { identity } from "./channel.js";
import { sampled } from "./sampled.js";
import type { Channel, Connection, Health, Stop, Store } from "./types.js";

// Namespace imports keep the module loadable in Svelte 4, which lacks the rune adapters.
const { fromStore, toStore } = { ...stores };
const { onMount, untrack = <T>(read: () => T) => read() } = { ...svelte };

type ValueOptions = {
  /** Show the newest value at most once per interval, in milliseconds. */
  readonly everyMs?: number;
};
type Target = object | null | undefined;
type Meta = ReturnType<typeof identity> | undefined;

function blame(meta: Meta, cause: unknown) {
  meta?.host.report("listener", meta.event, cause);
}

function admission(meta: Meta, cause: unknown) {
  // The core has already reported maxKeys rejections.
  if (!(
    cause instanceof RangeError &&
    cause.message === `${meta?.label}: Raise maxKeys or release a key.`
  ))
    blame(meta, cause);
}

type Input<T> =
  | T
  | (() => T)
  | {
      /** Send the current input immediately and each new one until stopped. */
      readonly subscribe: (run: (input: T) => void) => Stop;
    };

/** Read `current` in a Svelte 5 expression or use the store as `$value` in a component.
 * @example
 * const read = (value: Reading<number>) => value.current;
 */
export interface Reading<T> {
  /** This is the latest selection, reactive in Svelte 5. */
  readonly current: T;
  /** Send the current selection immediately and then only when it changes. */
  readonly subscribe: (run: (value: T) => void, invalidate?: Stop) => Stop;
}

function metadata(target: Target) {
  return target ? identity(target) : undefined;
}

function attempt(meta: Meta, action: Stop) {
  try {
    action();
  } catch (cause) {
    blame(meta, cause);
  }
}

function follow<T extends Target>(
  input: Input<T>,
  start: (target: T, live: () => boolean) => Stop | undefined,
  refresh?: () => boolean | undefined,
): Stop {
  let target: T;
  let stop: Stop | undefined;
  let version = 0;
  const getter = typeof input === "function" ? input : undefined;
  function change(next: T) {
    if (version < 0) return;
    if (stop && same(target, next) && refresh?.() !== false) return;
    const ticket = ++version;
    target = next;
    const previous = stop;
    stop = undefined;
    previous?.();
    if (ticket !== version) return;
    const detach = start(
      next,
      () => ticket === version && (!getter || same(next, untrack(getter))),
    );
    if (ticket === version) stop = detach;
    else detach?.();
  }
  // Even a getter that reverted to its original target may have skipped a notification.
  const release = getter
    ? (toStore?.(() => ({ target: getter() })).subscribe(({ target }) => change(target)) ??
      change(getter()))
    : input && "subscribe" in input && !("getSnapshot" in input)
      ? input.subscribe(change)
      : change(input as T);
  return () => {
    version = -1;
    stop?.();
    release?.();
  };
}

/** Listen for every event from mount until the component is destroyed. Pass a getter
 * for a changing channel in Svelte 5, or a store in Svelte 4. An absent channel pauses listening.
 * @example
 * function log(price: () => Channel<number> | undefined) {
 *   useEvent(price, n => console.log(n.toFixed(2)));
 * }
 */
export function useEvent<T, S>(
  channel: Input<Channel<T, S> | null | undefined>,
  handle: (event: T) => void,
): void {
  onMount(() =>
    follow(channel, (target, live) => {
      try {
        return target?.on((event) => live() && handle(event));
      } catch (cause) {
        admission(metadata(target), cause);
      }
    }),
  );
}

// Prepare both snapshots of a channel before delivering either one to Svelte stores.
type Group = Map<Stop, number>;
const groups = new WeakMap<object, Map<string, Group>>();
let serial = 0;
function group(meta: NonNullable<Meta>, refresh: Stop) {
  const { host, event, key } = meta;
  let channels = groups.get(host);
  if (!channels) groups.set(host, (channels = new Map<string, Group>()));
  const id = JSON.stringify([event, key]);
  let readers = channels.get(id);
  if (!readers) channels.set(id, (readers = new Map<Stop, number>()));
  const members = readers;
  members.set(refresh, ++serial);
  return {
    send: () =>
      batch(() => {
        const ceiling = serial;
        for (const [read, registered] of members) {
          if (registered > ceiling) break;
          read();
        }
      }),
    stop() {
      members.delete(refresh);
      if (!members.size) channels.delete(id);
    },
  };
}

// Match the store contract: invalidate a whole commit before running subscribers.
const pending: (() => Stop)[] = [];
let batching = false;
function batch(prepare: Stop) {
  if (batching) return prepare();
  batching = true;
  try {
    prepare();
    while (pending.length)
      pending
        .splice(0)
        .map((invalidate) => invalidate())
        .forEach((run) => run());
  } finally {
    pending.length = 0;
    batching = false;
  }
}

function reading<T extends object, S, R>(
  input: Input<T | null | undefined>,
  initial: S | undefined,
  resolve: (target: T) => Store<S | undefined>,
  select?: (state: S | undefined) => R,
  sampled?: boolean,
): Reading<S | R | undefined> {
  type Value = S | R | undefined;
  function project(state: S | undefined, meta?: Meta): Value {
    if (!select) return state;
    try {
      return select(state);
    } catch (cause) {
      blame(meta, cause);
      if (state !== undefined) return project(undefined);
    }
  }
  const empty = project(initial);
  let value = empty;
  let mounted = false;
  let release: Stop | undefined;
  let active:
    | {
        target: T | null | undefined;
        snapshot: () => S | undefined;
        refresh: Stop;
        failed: boolean;
      }
    | undefined;
  let memo:
    | {
        target: Target;
        state: S | undefined;
        ended: boolean | undefined;
        value: Value;
        stop: Stop | undefined;
      }
    | undefined;
  let validity: () => boolean = () => true;
  let missed = false;
  let revision = 0;
  const readers = new Set<(next: Value, meta: Meta, valid: () => boolean) => void>();
  const getter = typeof input === "function" ? input : undefined;

  function publish(next: Value, meta: Meta, valid = () => true) {
    const previous = validity;
    validity = valid;
    // A switch can invalidate queued deliveries before those readers mark a miss.
    if (!missed && Object.is(next, value) && (!batching || previous())) return;
    missed = false;
    value = next;
    batch(() => {
      for (const reader of readers) reader(next, meta, valid);
    });
  }

  function clearMemo() {
    const old = memo;
    memo = undefined;
    old?.stop?.();
  }

  function selection(target: T | null | undefined, state: S | undefined): Value {
    if (!select) return state;
    const meta = metadata(target);
    const run = meta?.host.run;
    const ended = run?.dead;
    if (memo && same(memo.target, target) && Object.is(memo.state, state) && memo.ended === ended)
      return memo.value;
    clearMemo();
    const current = { target, state, ended, value: empty, stop: undefined as Stop | undefined };
    memo = current;
    const valid = () =>
      mounted && run?.dead === ended && (!getter || same(target, untrack(getter)));
    if (toStore && !ended) {
      let starting: boolean | undefined;
      let first = true;
      // Skip the eager read before subscription. Preserve the first result while
      // toStore installs its dependency tracker.
      const projected = toStore(() => {
        if (starting !== undefined && memo === current && valid()) {
          const result = project(state, first || !starting ? meta : undefined);
          if (!starting || first) current.value = result;
          first = false;
        }
        return { value: current.value };
      });
      starting = true;
      const stop = projected.subscribe(({ value }) => {
        const entry = active;
        if (!starting && memo === current && valid() && entry && same(entry.target, target))
          publish(value, meta, () => active === entry && valid());
      });
      starting = false;
      if (memo === current && valid()) current.stop = stop;
      else stop();
    } else current.value = project(state, meta);
    return memo === current && valid() ? current.value : undefined;
  }

  function start() {
    if (!mounted || !readers.size || release) return;
    const stop = follow(
      input,
      (target, live) => {
        const meta = metadata(target);
        let source: Store<S | undefined> | undefined;
        const entry = { target, snapshot: () => source?.getSnapshot(), refresh, failed: false };
        active = entry;
        function refresh() {
          if (active !== entry || !live()) return;
          const ticket = ++revision;
          const ended = meta?.host.run.dead;
          const valid = () => active === entry && live() && meta?.host.run.dead === ended;
          const next = selection(target, entry.snapshot());
          if (revision === ticket && valid()) publish(next, meta, valid);
        }
        const related = meta && !sampled ? group(meta, refresh) : undefined;
        const notify = related?.send ?? refresh;
        let detach: Stop | undefined;
        try {
          if (target) {
            source = resolve(target);
            detach = observe(target, source, notify);
          }
        } catch (cause) {
          source = undefined;
          entry.failed = true;
          admission(meta, cause);
        }
        refresh();
        return () => {
          if (active === entry) {
            active = undefined;
            if (!memo || same(memo.target, target)) clearMemo();
          }
          related?.stop();
          detach?.();
        };
      },
      () => {
        if (active?.failed) return false;
        active?.refresh();
      },
    );
    // The first publication can replace the last reader before follow returns.
    if (mounted && readers.size && !release) release = stop;
    else stop();
  }

  function stop() {
    const detach = release;
    release = undefined;
    detach?.();
    // A leave callback can install the next first reader.
    if (release) return;
    clearMemo();
    publish(empty, undefined);
  }
  onMount(() => {
    mounted = true;
    start();
    return () => {
      mounted = false;
      stop();
    };
  });
  function subscribe(run: (value: Value) => void, invalidate?: Stop) {
    let live = true;
    let ready = false;
    let invalidated = false;
    let delivered = empty;
    function receive(next: Value, meta: Meta, valid: () => boolean) {
      if (!ready) return;
      pending.push(() => {
        if (!invalidated && invalidate && live && valid() && !Object.is(next, delivered)) {
          invalidated = true;
          attempt(meta, invalidate);
        }
        return () => {
          if (!live) return;
          if (!valid()) {
            missed = true;
            return;
          }
          if (!invalidated && Object.is(next, delivered)) return;
          invalidated = false;
          attempt(meta, () => run((delivered = next)));
        };
      });
    }
    function unsubscribe() {
      live = false;
      delivered = empty;
      readers.delete(receive);
      if (!readers.size) stop();
    }
    readers.add(receive);
    if (readers.size === 1) start();
    ready = true;
    try {
      run((delivered = validity() ? value : empty));
    } catch (cause) {
      blame(metadata(active?.target), cause);
      unsubscribe();
    }
    return unsubscribe;
  }
  const reactive = fromStore?.({ subscribe });
  return {
    subscribe,
    get current() {
      const result = reactive ? reactive.current : stores.get({ subscribe });
      if (!mounted || !active) return result;
      const target = getter ? untrack(getter) : active.target;
      const state = same(target, active.target)
        ? active.snapshot()
        : target && !sampled
          ? resolve(target).getSnapshot()
          : undefined;
      return untrack(() => selection(target, state));
    },
  };
}

/** Watch a connection or a channel without opening it. A supplied eventradio status store
 * starts idle on the server and on the first hydration render. A Svelte readable containing
 * an eventradio status store starts with undefined and first reads the store on mount.
 * An absent input has no status. Ending the session shows its terminal status.
 * @example
 * const badge = (price: Channel<number>) => useStatus(price.status);
 */
export function useStatus<T extends Connection | Health>(
  status: Store<T> | (() => Store<T>),
): Reading<T>;
export function useStatus<T extends Connection | Health>(
  status: Input<Store<T> | null | undefined>,
): Reading<T | undefined>;
export function useStatus(status: Input<Store<Connection | Health> | null | undefined>) {
  const store = typeof status === "function" ? status() : status;
  const first = store && "getSnapshot" in store ? initial(store) : undefined;
  return reading(status, first, (target) => target);
}

/** Read the latest value in a component. For a changing channel, pass a getter in Svelte 5
 * or a readable store in Svelte 4 or 5. An absent channel, the server and the first hydration
 * render all give the selector undefined. Call this during component initialization,
 * including from a function in a `.svelte.ts` module.
 *
 * A selector can read reactive state. Svelte receives a new result only if it changes
 * by `Object.is`. Sampling slows only this reader, not handlers. Channel freshness can
 * describe a newer value than the sample.
 * @example
 * const price = (quote: Channel<number>) => useValue(quote);
 * @example
 * const label = (quote: () => Channel<number> | null) =>
 *   useValue(quote, n => n?.toFixed(2) ?? "?", { everyMs: 200 });
 * @example
 * const useSample = (channel: Channel<number>) => useValue(channel, { everyMs: 200 });
 */
export function useValue<T, S, R>(
  channel: Input<Channel<T, S> | null | undefined>,
  select: (state: S | undefined) => R,
): Reading<R>;
// A selector can have its own everyMs property. Keep the original overloads last for Parameters.
export function useValue<T, S>(
  channel: Input<Channel<T, S> | null | undefined>,
  options: ValueOptions & { readonly call?: never },
): Reading<S | undefined>;
export function useValue<T, S>(
  channel: Input<Channel<T, S> | null | undefined>,
): Reading<S | undefined>;
export function useValue<T, S, R>(
  channel: Input<Channel<T, S> | null | undefined>,
  select: (state: S | undefined) => R,
  options?: ValueOptions,
): Reading<R>;
export function useValue<T, S, R>(
  channel: Input<Channel<T, S> | null | undefined>,
  select?: ((state: S | undefined) => R) | ValueOptions,
  options?: ValueOptions,
): Reading<S | R | undefined> {
  if (typeof select !== "function") {
    options = select ?? options;
    select = undefined;
  }
  const everyMs = options?.everyMs;
  return reading(
    channel,
    undefined,
    (target) => (everyMs === undefined ? target.value : sampled(target, everyMs)),
    select,
    everyMs !== undefined,
  );
}
