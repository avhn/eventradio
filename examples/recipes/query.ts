import type { QueryClient } from "@tanstack/query-core";
import type { Channel } from "eventradio";
import { refetch } from "eventradio/query";

/** Invalidate every page keyed by ["orders", { status: "open", page }].
 * @example
 * const listen = (cache: QueryClient, change: Channel<number>) => watchOpenOrders(cache, change);
 */
export function watchOpenOrders(cache: QueryClient, change: Channel<number>) {
  return refetch(change, cache, ["orders", { status: "open" }]);
}

/** A revision is only a hint. Check the actual cached revision each time.
 * @example
 * const listen = (cache: QueryClient, notice: Channel<number>) => watchInbox(cache, "lee", notice);
 */
export function watchInbox(cache: QueryClient, account: string, notice: Channel<number>) {
  const key = ["inbox", account];
  return refetch(notice, cache, key, {
    exact: true,
    when: (revision) => revision > (cache.getQueryData<{ revision: number }>(key)?.revision ?? -1),
  });
}

/** Keep a separate, event-only key for the latest few messages. No request writes this key.
 * @example
 * const listen = (cache: QueryClient, line: Channel<string>) => recentMessages(cache, "lee", line);
 */
export function recentMessages(cache: QueryClient, account: string, line: Channel<string>) {
  return line.on((message) => {
    cache.setQueryData<string[]>(["recent", account], (old = []) => [message, ...old.slice(0, 4)]);
  });
}
