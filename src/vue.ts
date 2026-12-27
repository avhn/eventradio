import * as vue from "vue";
import { initial, observe, same } from "./binding.js";
import { sampled } from "./sampled.js";
import type { Channel, Connection, Health, Stop, Store } from "./types.js";

type Input<H> = vue.MaybeRefOrGetter<H | null | undefined>;
type ValueOptions = {
  /** Show the newest value at most once per interval, in milliseconds. */
  readonly everyMs?: number;
};
function clientScope() {
  if (
    typeof window !== "undefined" &&
    !(vue.hasInjectionContext() && vue.inject(vue.ssrContextKey, null))
  )
    return vue.getCurrentScope();
}

type Target<H, V> = {
  handle: H | undefined;
  release?: Stop | undefined;
  source?: Store<V | undefined>;
};

function follow<H extends object, V>(
  input: Input<H>,
  bind: (target: Target<H, V>, current: () => boolean) => Stop | undefined,
  read?: (target: Target<H, V>) => void,
) {
  const scope = clientScope();
  if (!scope?.active) return;
  // A detached store may have been created during a component's setup. Only its own
  // scope can stop it. Vue 3.6 links child scopes instead of storing a detached flag.
  const owner = vue.getCurrentInstance() as { scope: vue.EffectScope } | null;
  const detached =
    (scope as { detached?: boolean }).detached ?? !(scope as { subs?: unknown }).subs;
  const component = owner
    ? scope === owner.scope || !detached
    : // Check the export before looking it up. This lets bundlers drop the lookup on Vue 3.3 and 3.5.
      "useInstanceInfo" in vue && (Reflect.get(vue, "useInstanceInfo") as () => unknown)();
  let active = !component;
  let current: Target<H, V> | undefined;
  // Null suspends the binding. An absent input instead publishes an empty snapshot.
  function change(handle: H | undefined | null) {
    const old = current;
    if (old && same(old.handle, handle)) return;
    // A leave callback can read the incoming snapshot, switch again or dispose the scope.
    const next: Target<H, V> | undefined = handle === null ? undefined : { handle };
    current = next;
    try {
      old?.release?.();
      if (!next?.handle || next !== current) return;
      next.release = bind(next, () => refresh() === next);
      if (next !== current) next.release?.();
    } catch (cause) {
      if (next === current) change(null);
      throw cause;
    }
  }
  // Keep input dependencies out of the component that reads the result. A synchronous
  // watcher can run before Vue schedules our own update.
  let handle: H | null | undefined;
  const pull = vue.effect(
    () => {
      // A getter that throws must not leave the previous login's channel attached.
      handle = undefined;
      handle = active ? (vue.toRaw(vue.toValue(input)) ?? undefined) : null;
    },
    {
      scheduler: refresh,
      onStop() {
        active = false;
        change(null);
      },
    },
  );
  function update() {
    change(active ? handle : null);
    if (current) read?.(current);
    return current;
  }
  try {
    update();
  } catch (cause) {
    pull.effect.stop();
    throw cause;
  }
  if (component) {
    function start() {
      active = scope!.active;
      refresh();
    }
    vue.onMounted(start);
    vue.onActivated(start);
    vue.onDeactivated(() => {
      active = false;
      refresh();
    });
  }
  function refresh() {
    try {
      pull();
    } finally {
      update();
    }
    return current;
  }
  return refresh;
}

function read<H extends object, V, R = V>(
  input: Input<H>,
  store: (handle: H) => Store<V | undefined>,
  initial?: V,
  select?: (value: V | undefined) => R,
) {
  const state: vue.ShallowRef<V | undefined> = vue.shallowRef(initial);
  const result: vue.ShallowRef<R | V | undefined> = select ? vue.shallowRef<R>() : state;
  let sync: Stop | undefined = undefined;
  if (select) {
    let choice: R | undefined;
    const pick = () => {
      let before: V | undefined;
      do {
        // A selector that throws must not leave an earlier result in place.
        choice = undefined;
        before = state.value;
        choice = select(before);
      } while (!Object.is(before, state.value));
    };
    if (clientScope()) {
      // Publish outside the effect. A synchronous watcher can replace the source and
      // must be able to run the selector again before the first publication returns.
      const run = vue.effect(pick, {
        scheduler() {
          sync?.();
          try {
            run();
          } finally {
            result.value = choice;
          }
        },
      });
    } else pick();
    result.value = choice;
  }
  function source(target: Target<H, V>) {
    return target.handle && (target.source ??= store(target.handle));
  }
  sync = follow<H, V>(
    input,
    (target, notify) => observe(target.handle!, source(target)!, notify),
    (target) => {
      state.value = source(target)?.getSnapshot();
    },
  );
  const value = vue.toRef(() => {
    sync?.();
    return result.value;
  });
  // Vue may retain the last read value. Advance that cache even when no consumer
  // reads again after the session is replaced or ended.
  if (sync)
    vue.effect(() => {
      void value.value;
    });
  return vue.shallowReadonly(value);
}

/** Listen for each new event after the component mounts. Call this in setup(), or call it
 * in scope.run() to listen until that scope stops. A cached component stops listening when
 * KeepAlive deactivates it and listens again on activation.
 * Pass a channel, a ref or a getter. An absent channel stops the listener.
 * @example
 * function useLog(price: Channel<number>) {
 *   useEvent(price, n => console.log(n.toFixed(2)));
 * }
 */
export function useEvent<T, S>(channel: Input<Channel<T, S>>, handle: (event: T) => void): void {
  follow(channel, (target, current) =>
    target.handle!.on((event) => {
      if (current()) return handle(event);
    }),
  );
}

/** Watch a connection or a channel without opening it. The readonly ref starts idle during
 * server rendering and hydration. If the store is absent, the ref holds undefined.
 * @example
 * function useHealth(price: Channel<number>) {
 *   return useStatus(price.status);
 * }
 */
export function useStatus<T extends Connection | Health>(
  status: vue.MaybeRefOrGetter<Store<T>>,
): Readonly<vue.ShallowRef<T>>;
export function useStatus<T extends Connection | Health>(
  status: Input<Store<T>>,
): Readonly<vue.ShallowRef<T | undefined>>;
export function useStatus(status: Input<Store<Connection | Health>>) {
  const first = vue.toValue(status);
  return read(status, (store) => store, first ? initial(first) : undefined);
}

/** Read the latest value in a readonly shallow ref. Pass a channel, a ref or a getter.
 * The value is undefined until the channel publishes a value, while the channel is absent
 * and during server rendering and hydration. A selector receives undefined in those cases
 * and can return a fallback. It can also read reactive state.
 * Sampling slows only this reader. A sampled value can be older than the channel status.
 * @example
 * function useLast(price: Channel<number>) {
 *   return useValue(price);
 * }
 * @example
 * function useLabel(price: Channel<number>) {
 *   return useValue(price, n => n?.toFixed(2) ?? "?", { everyMs: 100 });
 * }
 * @example
 * const useSample = (channel: Channel<number>) => useValue(channel, { everyMs: 200 });
 */
export function useValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
): Readonly<vue.ShallowRef<R>>;
// A selector can have its own everyMs property. Keep the original overloads last for Parameters.
export function useValue<T, S>(
  channel: Input<Channel<T, S>>,
  options: ValueOptions & { readonly call?: never },
): Readonly<vue.ShallowRef<S | undefined>>;
export function useValue<T, S>(
  channel: Input<Channel<T, S>>,
): Readonly<vue.ShallowRef<S | undefined>>;
export function useValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
  options?: ValueOptions,
): Readonly<vue.ShallowRef<R>>;
export function useValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select?: ((state: S | undefined) => R) | ValueOptions,
  options?: ValueOptions,
) {
  if (typeof select !== "function") {
    options = select ?? options;
    select = undefined;
  }
  const everyMs = options?.everyMs;
  return read(
    channel,
    (target) => (everyMs === undefined ? target.value : sampled(target, everyMs)),
    undefined,
    select,
  );
}
