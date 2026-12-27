import type { Attempt } from "eventradio";
import { graphql } from "eventradio/graphql";
import { signalR } from "eventradio/signalr";
import { socketIO, type Socket } from "eventradio/socket-io";
import { sse } from "eventradio/sse";
import { webSocket } from "eventradio/websocket";
import { fromWorker } from "eventradio/worker";

// Keep the callback annotations a 0.8.0 caller could have written before the shared name existed.
type LegacyRequest = Pick<Attempt, "signal" | "refresh">;
type LegacySocketRequest = { readonly signal: AbortSignal; readonly refresh: boolean };

/** Type check historical credential factories without starting a connection.
 * @example
 * const check: typeof legacyCredentials = legacyCredentials;
 */
export function legacyCredentials(makeSocket: () => Socket, makeWorker: () => Worker) {
  const url = "https://example.org/live";
  const events = { count: Number };
  const token = ({ signal, refresh }: LegacyRequest) => (signal.aborted || refresh ? "new" : "old");
  const plan = ({ signal, refresh }: LegacySocketRequest) => ({
    url: "wss://example.org/live",
    ...(signal.aborted || refresh ? { login: "new" } : {}),
  });
  return {
    feed: webSocket(plan, events),
    stream: sse(
      (request: LegacyRequest) => ({ url, headers: { authorization: token(request) } }),
      events,
    ),
    graph: graphql(
      "wss://example.org/live",
      {},
      { connectionParams: (request: LegacyRequest) => ({ token: token(request) }) },
    ),
    hub: signalR(url, events, { accessToken: token }),
    socket: socketIO(
      (request: LegacySocketRequest) => (request.signal.aborted ? "refused" : makeSocket()),
      events,
    ),
    worker: fromWorker(makeWorker, events, { token }),
  };
}
