import { sse, type StreamFetch } from "eventradio/sse";

/** Read named alerts over one authenticated stream.
 * @example
 * const feed = alerts(fetch, async () => "example");
 */
export function alerts(
  fetch: StreamFetch,
  token: (signal: AbortSignal, refresh: boolean) => Promise<string>,
) {
  return sse(
    async ({ signal, refresh }) => ({
      url: "https://inbox.example/alerts",
      headers: { Authorization: `Bearer ${await token(signal, refresh)}` },
    }),
    { alert: String, message: String },
    {
      fetch,
      asciiIds: true,
      classify: (status) => (status === 401 ? "refresh" : status === 403 ? "refused" : "retry"),
    },
  );
}
