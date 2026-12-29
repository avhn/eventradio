import type { QueryClient } from "@tanstack/query-core";
import { createClient, latest, type Options } from "eventradio";
import { poll } from "eventradio/poll";

/** Let poll run the reads. Put this count in a cache key with no query function.
 * The endpoint sends X-Open-Orders and uses 403 only for a final refusal.
 * @example
 * declare const cache: QueryClient;
 * const live = readOrderCount(cache, (signal) => fetch("/orders/count", { method: "HEAD", signal }));
 * live.end();
 */
export function readOrderCount(
  cache: QueryClient,
  load: (signal: AbortSignal) => Promise<Response>,
  options?: Options,
) {
  const orders = poll(
    async ({ signal, clock }) => {
      const response = await load(signal);
      const receivedAt = clock.now();
      const retryAfter = response.headers.get("Retry-After");
      if (response.status === 403) return { failure: "refused" };
      if (!response.ok) return { failure: "retry", retryAfter };
      return {
        nextMs: 5000,
        retryAfter,
        change: {
          event: "count",
          raw: { count: response.headers.get("X-Open-Orders"), receivedAt },
        },
      };
    },
    {
      count: latest((raw) => {
        if (
          !raw ||
          typeof raw !== "object" ||
          !("count" in raw) ||
          typeof raw.count !== "string" ||
          !/^\d+$/.test(raw.count) ||
          !Number.isSafeInteger(Number(raw.count)) ||
          !("receivedAt" in raw) ||
          typeof raw.receivedAt !== "number"
        )
          throw new TypeError("Send a nonnegative count and its arrival time.");
        return { count: Number(raw.count), receivedAt: raw.receivedAt };
      }),
    },
  );
  const live = createClient({ orders }, options);
  live.events.orders.count.on((sample) => cache.setQueryData(["timed-orders", "count"], sample));
  return live;
}
