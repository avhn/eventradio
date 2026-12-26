import type { Channel } from "eventradio";

interface Cache {
  setQueryData(key: readonly ["unread", string], value: number): unknown;
}

/** Write complete counts under the key for this account. Return a way to stop.
 * @example
 * const follow = (cache: Cache, unread: Channel<number>) => saveUnread(cache, "lee", unread);
 */
export function saveUnread(cache: Cache, account: string, unread: Channel<number>) {
  return unread.on((count) => {
    if (unread.status.getSnapshot().freshness === "current")
      cache.setQueryData(["unread", account], count);
  });
}
