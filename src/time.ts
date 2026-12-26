import type { Clock, Policy } from "./types.js";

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

export function settings(name: string, options: Policy) {
  const policy = {
    connectTimeoutMs: 10000,
    joinTimeoutMs: 10000,
    answerTimeoutMs: 10000,
    keepMs: 100,
    stableMs: 30000,
    retryMinMs: 250,
    retryMaxMs: 30000,
    maxKeys: 4096,
    limits: { count: 4096, bytes: 262144, ageMs: 5000 },
    ...options,
    silenceMs: options.silenceMs ?? Infinity,
  };
  const { limits, keepMs, retryMinMs, retryMaxMs } = policy;
  if (
    ![
      policy.connectTimeoutMs,
      policy.joinTimeoutMs,
      policy.answerTimeoutMs,
      policy.stableMs,
      retryMinMs,
      retryMaxMs,
      policy.maxKeys,
      limits.count,
      limits.bytes,
      limits.ageMs,
      options.silenceMs ?? 1,
      keepMs === 0 ? 1 : keepMs,
    ].every(positive) ||
    retryMaxMs < retryMinMs
  )
    throw new RangeError(`${name}: Check the limits.`);
  return policy;
}

export function delay(policy: ReturnType<typeof settings>, failures: number, clock: Clock) {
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
