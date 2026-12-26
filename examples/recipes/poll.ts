import { latest } from "eventradio";
import { poll } from "eventradio/poll";
import { sse, type StreamFetch } from "eventradio/sse";

const events = {
  unread: latest((raw) => {
    if (typeof raw !== "string" || !/^\d+$/.test(raw) || !Number.isSafeInteger(Number(raw)))
      throw new Error("inbox.unread: Send a nonnegative integer as text.");
    return Number(raw);
  }),
};

/** Read the counts in order from the comma-separated X-Unread header.
 * This endpoint denies access permanently with a 403.
 * @example
 * import { createClient } from "eventradio";
 * const live = createClient({ inbox: pollInbox(fetch) });
 * live.events.inbox.unread.on(console.log);
 * live.end();
 */
export function pollInbox(load: (url: string, init: RequestInit) => Promise<Response>) {
  return poll(
    async ({ signal, cursor }) => {
      const { status, headers } = await load("https://inbox.example/count", {
        method: "HEAD",
        cache: "no-store",
        signal,
        headers: cursor ? { "If-None-Match": cursor } : {},
      });
      const retryAfter = headers.get("Retry-After");
      if (status === 403) return { failure: "refused" };
      if (status === 304) return { status, nextMs: 30000, retryAfter };
      if (status !== 200) return { failure: "retry", retryAfter };
      return {
        nextMs: 5000,
        retryAfter,
        cursor: headers.get("ETag"),
        change: (headers.get("X-Unread") ?? "").split(",").map((count) => ({
          event: "unread" as const,
          raw: count.trim(),
        })),
      };
    },
    events,
    { conditional: true, equal: Object.is },
  );
}

/** Use this source instead when the server can send an unread event for each change.
 * @example
 * import { createClient } from "eventradio";
 * const live = createClient({ inbox: streamInbox(fetch) });
 * live.events.inbox.unread.on(console.log);
 * live.end();
 */
export function streamInbox(fetch: StreamFetch) {
  return sse("https://inbox.example/events", events, { fetch });
}
