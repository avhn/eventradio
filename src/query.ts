import { identity } from "./channel.js";
import { noop, type Run } from "./list.js";
import type { Channel, Stop } from "./types.js";

type Part =
  | string
  | number
  | boolean
  | null
  | readonly Part[]
  | {
      /** Object properties with undefined values do not affect the hash. */
      readonly [name: string]: Part | undefined;
    };

/** Use an array of plain JSON values with Query's default hash. Omit unused properties.
 * Before matching a prefix, eventradio drops properties whose value is undefined. This can
 * match more keys than passing the same filter directly to Query. If a TypeScript interface
 * lacks a string index signature, spread the filter into a new object as shown below.
 * Numbers must be finite. Use at most 32 array items and object properties in total,
 * up to 8 levels deep and 2048 bytes of JSON.
 * @example
 * interface Filter { status: "open" | "closed" }
 * export const orders = (filter: Filter): QueryKey => ["orders", { ...filter, page: 2 }];
 */
export type QueryKey = readonly Part[];

type Match<K> = {
  /** Use the key given to refetch. */
  readonly queryKey: K;
  /** Match only the full key when true. */
  readonly exact: boolean;
};

/** Pass the QueryClient your app already uses. Only these two methods are needed.
 * @example
 * const watch = (cache: QueryClient, change: Channel<number>) => refetch(change, cache, ["orders"]);
 */
export interface QueryClient<K extends QueryKey = QueryKey> {
  /** Inspect matching requests that began before the change. */
  readonly getQueryCache: () => {
    /** Find active queries that the invalidation could join. */
    readonly findAll: (
      filters: Match<K> & {
        /** Look for active queries only. */
        readonly type: "active";
        /** Ignore idle and paused requests. */
        readonly fetchStatus: "fetching";
      },
    ) => readonly {
      /** This request can outlive a rejection from another matching query. */
      readonly promise: Promise<unknown> | undefined;
      /** Check whether the first result has arrived. */
      readonly state: {
        /** This is undefined until the first result arrives. */
        readonly data: unknown;
      };
    }[];
  };
  /** Invalidate matches and ask Query to refetch eligible active queries. */
  readonly invalidateQueries: (
    filters: Match<K> & {
      /** Invalidate inactive queries without requesting a fetch for them. */
      readonly refetchType: "active";
      /** A follow-up must not retry failed queries. */
      readonly predicate?: (query: {
        /** Inspect the result of the previous request. */
        readonly state: {
          /** Query sets this to error after a failed request. */
          readonly status: string;
        };
      }) => boolean;
    },
    options: {
      /** Replace an older request when the cache already has data. */
      readonly cancelRefetch: true;
      /** Let the session report a rejected refresh. */
      readonly throwOnError: true;
    },
  ) => Promise<unknown>;
}

function snapshot<K extends QueryKey>(key: K, invalid: () => never) {
  let parts = 0;
  function copy(value: unknown, depth: number): Part {
    if (depth > 8) invalid();
    if (
      value === null ||
      typeof value === "boolean" ||
      (typeof value === "number" && Number.isFinite(value)) ||
      (typeof value === "string" && value.length <= 2048)
    )
      return value;
    if (Array.isArray(value)) {
      parts += value.length;
      if (parts > 32) invalid();
      return Array.from({ length: value.length }, (_, i) => copy(value[i], depth + 1));
    }
    if (typeof value !== "object") invalid();
    const prototype: unknown = Object.getPrototypeOf(value);
    if (prototype !== null && prototype !== Object.prototype) invalid();
    const names = Object.keys(value);
    parts += names.length;
    if (parts > 32 || names.some((name) => name.length > 2048)) invalid();
    const result: Record<string, Part> = {};
    for (const name of names.sort()) {
      const item = (value as Record<string, unknown>)[name];
      if (item === undefined) continue;
      const child = copy(item, depth + 1);
      // Query's default hash assigns to an ordinary object, so __proto__ is not an own key.
      if (name !== "__proto__") result[name] = child;
    }
    return result;
  }
  if (!Array.isArray(key)) invalid();
  const queryKey = copy(key, 0) as unknown as K;
  const id = JSON.stringify(queryKey);
  if (encodeURIComponent(id).replace(/%../g, " ").length > 2048) invalid();
  return { queryKey, id };
}

type Binding = ReturnType<typeof identity> & {
  exact: boolean;
  /** End the pause after an unreadable message. */
  rest?: Stop | undefined;
};
interface Pool {
  sessions: WeakMap<Run, Map<string, ReturnType<typeof group>>>;
  busy: Set<string>;
  waiting: Set<{ id: string; start: Stop }>;
}
const pools = new WeakMap<object, Pool>();

function drain(pool: Pool) {
  for (const job of pool.waiting) {
    if (pool.busy.size === 4) break;
    if (!pool.busy.has(job.id)) {
      pool.waiting.delete(job);
      job.start();
    }
  }
}

// A stuck request still owns its physical slot. Its promise must not keep the session alive.
function reserve(pool: Pool, id: string) {
  pool.busy.add(id);
  const slot: { notify?: (failed: boolean, cause: unknown, joined: boolean) => void } = {};
  const initial: Promise<unknown>[] = [];
  function release(failed: boolean, cause?: unknown, joined = initial.length > 0) {
    pool.busy.delete(id);
    slot.notify?.(failed, cause, joined);
    drain(pool);
  }
  function failure(cause: unknown) {
    if (!initial.length) return release(true, cause);
    // Query rejects on the first error. A different list may still replace newer data.
    void Promise.allSettled(initial).then((results) =>
      release(
        true,
        cause,
        results.some((result) => result.status === "fulfilled"),
      ),
    );
  }
  return { slot, initial, success: () => release(false), failure };
}

function group<K extends QueryKey>(
  run: Run,
  pool: Pool,
  cache: QueryClient<K>,
  id: string,
  queryKey: K,
  batchMs: number,
  spreadMs: number,
) {
  const { clock } = run;
  const job = { id, start };
  const bindings = new Set<Binding>();
  // A precautionary refresh may join a pending first fetch, but cannot request another one.
  let pending = new Map<Binding, boolean>();
  let running: typeof pending | undefined;
  let timer: Stop | undefined, revoke: Stop | undefined;
  function cancel() {
    timer?.();
    timer = undefined;
    pool.waiting.delete(job);
  }
  let last = -Infinity;
  function schedule() {
    const now = clock.now();
    if (now < last) cancel();
    last = now;
    if (!pending.size || timer || pool.waiting.has(job) || run.paused || run.dead) return;
    const due = now + batchMs + Math.floor(clock.random() * spreadMs);
    function arm() {
      const stop = clock.after(Math.max(0, due - clock.now()), () => {
        if (timer !== stop) return;
        if (clock.now() < due) return arm();
        timer = undefined;
        pool.waiting.add(job);
        drain(pool);
      });
      timer = stop;
    }
    arm();
  }
  function trigger(binding: Binding) {
    if (bindings.has(binding)) {
      pending.set(binding, true);
      schedule();
    }
  }
  function start() {
    const work = (running = pending);
    pending = new Map();
    const call = reserve(pool, id);
    function finish(code?: "refresh" | "timeout", cause?: unknown, joined = false) {
      if (running !== work) return;
      revoke?.();
      if (run.dead) return;
      if (joined) {
        for (const [binding, external] of work)
          if (external && !pending.has(binding)) pending.set(binding, false);
        schedule();
      }
      const first = work.keys().next().value;
      if (code)
        first?.host.report(
          code,
          first.event,
          cause,
          undefined,
          first.trace,
          "Check the query refresh.",
        );
    }
    const until = clock.now() + 30_000;
    const expired = () => clock.now() >= until;
    const stop = clock.after(30_000, () => finish("timeout", undefined, call.initial.length > 0));
    revoke = () => {
      stop();
      delete call.slot.notify;
      call.initial.length = 0;
      running = revoke = undefined;
    };
    call.slot.notify = (failed, cause, joined) =>
      finish(expired() ? "timeout" : failed ? "refresh" : undefined, cause, joined);
    const active = () => running === work && !run.dead && !run.paused && !expired();
    try {
      for (const binding of work.keys()) binding.host.check();
      let traced = false;
      while (active()) {
        // A prefix covers exact requests in this batch, not in later exact-only batches.
        const count = work.size;
        let exact = true,
          external = false;
        for (const [binding, changed] of work) {
          exact &&= binding.exact;
          external ||= changed;
        }
        if (external) {
          const fetching = cache
            .getQueryCache()
            .findAll({ queryKey, exact, type: "active", fetchStatus: "fetching" });
          for (const { state, promise } of fetching)
            if (state.data === undefined && promise) call.initial.push(promise);
        }
        if (run.trace && !traced) {
          traced = true;
          work.keys().next().value?.trace?.("refresh");
        }
        // Cache and trace callbacks can remove the only prefix. New bindings go into pending.
        if (count !== work.size) {
          call.initial.length = 0;
          continue;
        }
        if (!active()) break;
        cache
          .invalidateQueries(
            {
              queryKey,
              exact,
              refetchType: "active",
              ...(!external && { predicate: (query) => query.state.status !== "error" }),
            },
            { cancelRefetch: true, throwOnError: true },
          )
          .then(call.success, call.failure);
        return;
      }
      call.success();
    } catch (cause) {
      call.failure(cause);
    }
  }
  function update(wake?: boolean) {
    if (run.paused || run.dead) {
      cancel();
      running?.forEach((_, binding) => pending.set(binding, true));
      revoke?.();
      for (const binding of bindings) binding.rest?.();
    }
    if (run.dead) {
      bindings.clear();
      pending.clear();
      pool.sessions.delete(run);
      return;
    }
    if (wake) for (const binding of bindings) pending.set(binding, true);
    schedule();
  }
  run.jobs.add(update);
  return {
    batchMs,
    spreadMs,
    bindings,
    trigger,
    remove(binding: Binding) {
      if (!bindings.delete(binding)) return;
      binding.rest?.();
      pending.delete(binding);
      if (!pending.size) cancel();
      running?.delete(binding);
      if (!running?.size) revoke?.();
      if (!bindings.size) {
        run.jobs.delete(update);
        pool.sessions.get(run)?.delete(id);
      }
    },
  };
}

/** Invalidate matches on changes, loss of coverage and each new ready number, including the first.
 * Query refetches eligible active queries. Static and disabled queries do not fetch on
 * invalidation. A paused request can wait. An observer can still report isStale as false.
 * The key is copied when you call refetch.
 * Calls for the same session, cache and key share one schedule. Use the same delays for
 * all of them. At most four calls run per cache, one per key. After 30 seconds a stuck call is
 * reported but still occupies its slot until it settles.
 *
 * Stop this binding with the returned function or end the session. Neither cancels a request
 * inside Query. Use a separate private cache per login, or login-specific keys and cancel the
 * old requests yourself. For a complete value you can instead call setQueryData from channel.on.
 * @example
 * const watch = (count: Channel<number>, cache: QueryClient) =>
 *   refetch(count, cache, ["mail", "lee"], { batchMs: 50 });
 */
export function refetch<T, S, const K extends QueryKey = QueryKey>(
  channel: Channel<T, S>,
  cache: QueryClient<K>,
  key: K,
  options: {
    /** Set this to true to match just this key. By default, Query matches a prefix. */
    readonly exact?: boolean;
    /** Wait this long after the first change. The default is 25 milliseconds. */
    readonly batchMs?: number;
    /** Add a random delay below this many milliseconds. The default is 250. */
    readonly spreadMs?: number;
    /** Filter changes, for example by comparing a revision with the cache. This never filters a ready or a loss. */
    readonly when?: (event: T) => boolean;
  } = {},
): Stop {
  const binding: Binding = { ...identity(channel), exact: options.exact ?? false };
  const {
    host: { run },
    label,
  } = binding;
  if (run.dead) return noop;
  const { batchMs = 25, spreadMs = 250, when } = options;
  function invalid(
    action = "Use up to 32 JSON parts, 8 levels and 2048 bytes per query key.",
  ): never {
    throw new RangeError(`${label}: ${action}`);
  }
  if (![batchMs, spreadMs, batchMs + spreadMs].every((n) => Number.isSafeInteger(n) && n >= 0))
    invalid("Use whole delays of zero or more.");
  const { queryKey, id } = snapshot(key, invalid);
  let pool = pools.get(cache);
  if (!pool) {
    pool = { sessions: new WeakMap(), busy: new Set(), waiting: new Set() };
    pools.set(cache, pool);
  }
  let keys = pool.sessions.get(run);
  if (!keys) {
    keys = new Map();
    pool.sessions.set(run, keys);
  }
  let batch = keys.get(id);
  if (!batch) {
    if (keys.size >= 1024) invalid("Release a query key first.");
    keys.set(id, (batch = group(run, pool, cache, id, queryKey, batchMs, spreadMs)));
  } else if (batchMs !== batch.batchMs || spreadMs !== batch.spreadMs)
    invalid("Use the same delays for this key.");
  batch.bindings.add(binding);
  const trigger = () => batch.trigger(binding);
  let pause = 0,
    again = false;
  // A server can keep sending messages that this app cannot read. Refresh at once, then less
  // and less often until a whole pause passes without one.
  function unread() {
    again = true;
    if (binding.rest) return;
    again = false;
    trigger();
    pause = Math.min(pause * 2 || 500, 30_000);
    const stop = run.clock.after(pause, () => {
      binding.rest = undefined;
      if (again) unread();
      else pause = 0;
    });
    binding.rest = () => {
      stop();
      binding.rest = undefined;
      pause = 0;
    };
  }
  const status = channel.status;
  const initial = status.getSnapshot();
  let losses = initial.losses,
    recover = initial.freshness === "stale",
    active = false,
    ready = 0;
  const check = () => {
    const health = status.getSnapshot();
    if (health.phase === "refused" || health.phase === "ended") return batch.remove(binding);
    const lost = health.losses !== losses;
    losses = health.losses;
    // A loss on an open subscription is a message that could not be read.
    if (lost && health.phase === "active" && active && health.ready === ready) return unread();
    active = health.phase === "active";
    if (lost) recover = true;
    if (health.phase === "active" && (recover || health.ready > ready)) {
      ready = health.ready;
      recover = false;
      trigger();
    } else if (lost) trigger();
  };
  let unwatch = noop;
  try {
    if (recover) trigger();
    unwatch = status.subscribe(check);
    const release = channel.on((value) => {
      if (!when || when(value)) trigger();
    });
    check();
    return () => {
      batch.remove(binding);
      unwatch();
      release();
    };
  } catch (cause) {
    batch.remove(binding);
    unwatch();
    throw cause;
  }
}
