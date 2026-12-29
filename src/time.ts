import type { Clock, Limits, Policy } from "./types.js";

export const defaults: Clock = {
  now: () => Date.now(),
  random: () => Math.random(),
  after(ms, run) {
    let timer: ReturnType<typeof setTimeout> | undefined;
    // A wall clock correction cannot tell us how late a timer was.
    function arm(left: number) {
      const part = Math.min(left, 2 ** 31 - 1);
      const handle = setTimeout(() => {
        if (timer !== handle) return;
        timer = undefined;
        if (left > part) arm(left - part);
        else run();
      }, part);
      timer = handle;
    }
    arm(Math.ceil(ms));
    return () => {
      if (timer !== undefined) clearTimeout(timer);
      timer = undefined;
    };
  },
};

// Wall time can be fractional even when every configured duration is whole.
export function timestamp(at: unknown): at is number {
  return typeof at === "number" && Math.abs(at) <= Number.MAX_SAFE_INTEGER;
}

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

// Read known fields on the original object, including getters inherited from a class.
export function policy(options: Policy, copy: Policy = {}) {
  for (const key of [
    ...Object.keys(times),
    "limits",
    "silenceMs",
    "retryOnReturn",
  ] as (keyof Policy)[])
    if (key in options) Object.assign(copy, { [key]: options[key] });
  return copy;
}

export function settings(name: string, options: Policy) {
  const values = { ...times };
  const { limits: part, silenceMs } = options;
  const limits = bounded(part, { count: 4096, bytes: 262144, ageMs: 5000 });
  for (const option of Object.keys(times) as (keyof typeof times)[]) {
    if (option in options) values[option] = options[option]!;
    if (option !== "keepMs" || values.keepMs !== 0) whole(name, option, values[option]);
  }
  whole(name, "silenceMs", silenceMs ?? 1);
  for (const option in limits) whole(name, `limits.${option}`, limits[option as keyof Limits]);
  if (values.retryMaxMs < values.retryMinMs)
    throw new RangeError(`${name}: Set retryMaxMs to at least retryMinMs.`);
  return {
    ...values,
    limits,
    retryOnReturn: options.retryOnReturn === true,
    silenceMs: silenceMs ?? Infinity,
  };
}

export type Settings = ReturnType<typeof settings>;

export function delay(policy: Settings, failures: number, clock: Clock, sample = clock.random()) {
  const window = Math.min(policy.retryMaxMs, policy.retryMinMs * 2 ** (failures - 1));
  const half = Math.floor(window / 2);
  return window - half + Math.floor(sample * (half + 1));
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
