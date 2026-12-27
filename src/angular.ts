import {
  afterNextRender,
  ApplicationRef,
  computed,
  DestroyRef,
  effect,
  inject,
  Injector,
  NgZone,
  signal,
  type Signal,
  untracked,
  VERSION,
} from "@angular/core";
import { initial, observe, same } from "./binding.js";
import { noop } from "./list.js";
import { sampled } from "./sampled.js";
import type { Channel, Connection, Health, Stop, Store } from "./types.js";

type Input<H> = H | null | undefined | Signal<H | null | undefined>;
type Lifetime = {
  /** Use this injector's lifetime instead of the current injection context. */
  readonly injector?: Injector;
};
type ValueOptions = Lifetime & {
  /** Show the newest value at most once per interval, in milliseconds. */
  readonly everyMs?: number;
};

type Switch = (attach: Stop[]) => void;
const applications = new WeakMap<ApplicationRef, Set<Switch>>();

// Release obsolete registrations before admitting any replacements.
function switchAll(readers: Set<Switch>) {
  const attach: Stop[] = [];
  for (const prepare of readers) prepare(attach);
  // A rejected key cannot prevent an unrelated binding from attaching.
  let rethrow = noop;
  for (const connect of attach) {
    try {
      connect();
    } catch (cause) {
      rethrow = () => {
        throw cause;
      };
    }
  }
  rethrow();
}

function watch<T, S>(
  input: Input<Channel<T, S>>,
  options?: ValueOptions,
  handleEvent?: (event: T) => void,
): Signal<S | undefined>;
function watch(
  input: Input<Store<Connection | Health>>,
  options?: Lifetime,
): Signal<Connection | Health | undefined>;
function watch<T, S>(
  input: Input<Channel<T, S> | Store<Connection | Health>>,
  { injector = inject(Injector), everyMs }: ValueOptions = {},
  handleEvent?: (event: T) => void,
) {
  const current = computed(() => (typeof input === "function" ? input() : input), { equal: same });
  type Target = ReturnType<typeof current>;
  type Value = S | Connection | Health | undefined;
  const revision = signal(0);
  let active: Target | undefined;
  let display: Store<S | undefined> | undefined;
  let destroyed = false;
  let frozen: () => Value;
  let detach: Stop = noop;
  const read = computed((): Value => {
    const ready = revision();
    if (destroyed) return frozen();
    const handle = current();
    if (!handle) return;
    if ("on" in handle) {
      if (ready) return ((handle === active && display) || handle.value).getSnapshot();
    } else return ready ? handle.getSnapshot() : initial(handle);
  });
  afterNextRender(
    () => {
      const app = injector.get(ApplicationRef);
      const readers = applications.get(app) ?? new Set<Switch>();
      applications.set(app, readers);
      const zone = VERSION.major === "17" ? injector.get(NgZone) : undefined;
      let scheduled = false;
      function notify() {
        untracked(() => revision.update((n) => n + 1));
        if (zone?.isStable && !scheduled) {
          scheduled = true;
          queueMicrotask(() => {
            scheduled = false;
            zone.run(noop);
          });
        }
      }
      const prepare: Switch = (attach) => {
        let target: Target;
        try {
          target = current();
        } catch {
          // Its own effect reports the failure. Release this reader without blocking others.
          target = undefined;
        }
        if (target === active) return;
        const release = detach;
        detach = noop;
        release();
        active = target;
        display = undefined;
        if (!target || destroyed) return;
        attach.push(() => {
          if (destroyed || current() !== target) return;
          const handle = target;
          let stop = noop;
          try {
            if ("on" in handle && handleEvent) {
              stop = handle.on((event) =>
                untracked(() => {
                  if (destroyed || current() !== target) return;
                  if (zone) notify();
                  return handleEvent(event);
                }),
              );
            } else {
              const store =
                "getSnapshot" in handle
                  ? handle
                  : everyMs === undefined
                    ? handle.value
                    : (display = sampled(handle, everyMs));
              stop = observe(handle, store, notify);
              notify();
            }
          } catch (cause) {
            stop();
            display = undefined;
            throw cause;
          }
          if (destroyed) stop();
          else detach = stop;
        });
      };
      injector.get(DestroyRef).onDestroy(() =>
        untracked(() => {
          // An earlier abort listener may destroy the injector before our notification.
          notify();
          try {
            const last = read();
            frozen = () => last;
          } catch (cause) {
            // Preserve the error for readers without interrupting injector cleanup.
            frozen = () => {
              throw cause;
            };
          }
          destroyed = true;
          readers.delete(prepare);
          notify();
          detach();
        }),
      );
      notify();
      readers.add(prepare);
      effect(
        () => {
          let changed = true;
          try {
            changed = current() !== active;
          } finally {
            if (changed) untracked(() => switchAll(readers));
          }
        },
        { injector },
      );
    },
    { injector },
  );
  return read;
}

/** Listen to future events after Angular's next browser render callback. The handler runs
 * synchronously in the same zone that delivers the event. Changing or clearing the channel
 * stops delivery from the previous one. Call this in a component field initializer or
 * constructor, or pass an injector. Angular removes the listener on destruction.
 * @example
 * function logPrices(price: Channel<number>) {
 *   injectEvent(price, n => console.log(n.toFixed(2)));
 * }
 */
export function injectEvent<T, S>(
  channel: Input<Channel<T, S>>,
  handle: (event: T) => void,
  options?: Lifetime,
): void {
  watch(channel, options, handle);
}

/** Watch a connection or a channel without opening it. The server shows an idle status.
 * The browser shows idle until Angular's next browser render callback. An absent store gives undefined until the input signal supplies one.
 * Ending the session updates the signal to its terminal status.
 * @example
 * function watchPrice(price: Channel<number>) {
 *   return injectStatus(price.status);
 * }
 */
export function injectStatus<T extends Connection | Health>(
  status: Store<T> | Signal<Store<T>>,
  options?: Lifetime,
): Signal<T>;
export function injectStatus<T extends Connection | Health>(
  status: Input<Store<T>>,
  options?: Lifetime,
): Signal<T | undefined>;
export function injectStatus(
  status: Input<Store<Connection | Health>>,
  options?: Lifetime,
): Signal<Connection | Health | undefined> {
  return watch(status, options);
}

/** Read the latest value as a signal. It starts as undefined and listens after Angular's
 * next browser render callback. Pass a signal to change channels or set it to null or undefined to stop
 * listening. A selector receives undefined when there is no value and can return a fallback.
 * It can read other signals. Angular compares its results with `Object.is`.
 * Sampling slows only this reader. Freshness describes the channel, not an older sample.
 * @example
 * function watchCount(unread: Channel<number>) {
 *   return injectValue(unread);
 * }
 * @example
 * function watchLast(quote: Channel<{ last: number }>) {
 *   return injectValue(quote, value => value?.last, { everyMs: 200 });
 * }
 */
export function injectValue<T, S>(
  channel: Input<Channel<T, S>>,
  options?: ValueOptions,
): Signal<S | undefined>;
export function injectValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
  options?: ValueOptions,
): Signal<R>;
export function injectValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select?: ((state: S | undefined) => R) | ValueOptions,
  options?: ValueOptions,
): Signal<S | R | undefined> {
  if (typeof select !== "function") return watch(channel, select);
  const value = watch(channel, options);
  return computed(() => select(value()));
}
