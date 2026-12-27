import type { Clock, Limits, Policy } from "./types.js";

export const defaults: Clock = {
  now: () => Date.now(),
  random: () => Math.random(),
  after(ms, run) {
    const timer = setTimeout(run, Math.min(ms, 2 ** 31 - 1));
    return () => clearTimeout(timer);
  },
};

export function positive(n: number) {
  return Number.isSafeInteger(n) && n > 0;
}

/** Take each missing limit from base. Limits can be an object of a class, so read them by name.
 * @example
 * const small = bounded({ count: 16 }, { count: 4096, bytes: 262144, ageMs: 5000 });
 */
export function bounded(limits: Partial<Limits> = {}, base: Limits): Limits {
  const { count = base.count, bytes = base.bytes, ageMs = base.ageMs } = limits;
  return { count, bytes, ageMs };
}

/** Name the option that a timer or a queue cannot use.
 * @example
 * whole("market", "keepMs", 100);
 */
export function whole(owner: string, option: string, value: number) {
  if (!positive(value)) throw new RangeError(`${owner}: Set ${option} to a positive integer.`);
}

export function settings(name: string, options: Policy) {
  const times = {
    connectTimeoutMs: 10000,
    joinTimeoutMs: 10000,
    answerTimeoutMs: 10000,
    keepMs: 100,
    stableMs: 30000,
    retryMinMs: 250,
    retryMaxMs: 30000,
    maxKeys: 4096,
  };
  // Read these two by name. In an object of a class they can be getters.
  const { limits: part, silenceMs, ...given } = options;
  const limits = bounded(part, { count: 4096, bytes: 262144, ageMs: 5000 });
  const policy = { ...times, ...given, limits, silenceMs: silenceMs ?? Infinity };
  // An adapter can pass its own options along. Check only the ones that belong to a policy.
  for (const option in times)
    if (option !== "keepMs" || policy.keepMs !== 0)
      whole(name, option, policy[option as keyof typeof times]);
  whole(name, "silenceMs", silenceMs ?? 1);
  for (const option in limits) whole(name, `limits.${option}`, limits[option as keyof Limits]);
  if (policy.retryMaxMs < policy.retryMinMs)
    throw new RangeError(`${name}: Set retryMaxMs to at least retryMinMs.`);
  return policy;
}

export type Settings = ReturnType<typeof settings>;

export function delay(policy: Settings, failures: number, clock: Clock) {
  const window = Math.min(policy.retryMaxMs, policy.retryMinMs * 2 ** Math.min(failures - 1, 30));
  const half = Math.floor(window / 2);
  return window - half + Math.floor(clock.random() * (half + 1));
}

// The socket can belong to a different window. The native getter checks the buffer itself.
export function buffer(value: unknown): value is ArrayBuffer {
  if (!value || typeof value !== "object" || !("byteLength" in value)) return false;
  try {
    Reflect.get(ArrayBuffer.prototype, "byteLength", value);
    return true;
  } catch {
    return false;
  }
}

export function size(value: unknown) {
  return Math.max(
    1,
    typeof value === "string"
      ? value.length * 3
      : ArrayBuffer.isView(value) || buffer(value)
        ? value.byteLength
        : 1024,
  );
}
