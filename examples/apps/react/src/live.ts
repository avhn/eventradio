import { createClient, type Trace } from "eventradio";
import { page } from "eventradio/resume";
import { tabs } from "eventradio/tabs";
import { channels, webSocket, type SocketOptions } from "eventradio/websocket";
import { boardEvents, type History } from "../shared/events.js";
import type { Login } from "../shared/model.js";
import type { Grant } from "./sessions.js";

export interface LiveOptions {
  // The address of the WebSocket.
  readonly url: string;
  // Disconnect after this long in the background.
  readonly pauseAfterMs?: number;
  // Records decisions for the developer panel.
  readonly trace?: Trace | undefined;
  // Replaces the built-in WebSocket, for tests.
  readonly make?: SocketOptions["make"];
}

// The live side of one sign-in. End the client before another account takes over.
export function createLive(login: Login, grant: Grant, options: LiveOptions) {
  const history: History = async (event, request, after) => {
    const query = new URLSearchParams({ event, key: request.key! });
    // Without a position the server answers with the whole state.
    if (after !== undefined) query.set("after", JSON.stringify(after));
    if (after !== undefined && request.next !== undefined) {
      query.set("head", JSON.stringify(request.head));
      query.set("next", request.next);
    }
    const response = await grant.api(`/history?${query}`, { signal: request.signal });
    if (response.status === 403) return "refused";
    if (!response.ok) throw new Error(`board.${event}: The history could not be read. Try again.`);
    return response.json();
  };
  const source = webSocket(
    async ({ signal, refresh }) => {
      const access = refresh ? await grant.refresh(signal) : grant.access();
      if (!access) return "refused";
      return { url: options.url, login: JSON.stringify({ login: access }) };
    },
    boardEvents(history),
    {
      protocol: {
        ...channels,
        // A dead line can stay silent for minutes. A ping finds out sooner.
        heartbeat: { everyMs: 10_000, frame: () => "ping", confirms: true },
        read: (frame) => (frame === "pong" ? { type: "pong" } : channels.read(frame)),
      },
      close: (code) => (code === 4401 ? "refresh" : "retry"),
      retryMinMs: 500,
      retryMaxMs: 8000,
      ...(options.make && { make: options.make }),
    },
  );
  // All tabs of this account share one connection. The name keeps accounts apart.
  const board = tabs(source, { name: `depot-board:${login.account.id}` });
  return createClient(
    { board },
    {
      lifecycle: page({ pauseAfterMs: options.pauseAfterMs ?? 15_000 }),
      ...(options.trace && { trace: options.trace }),
    },
  );
}

export type Live = ReturnType<typeof createLive>;
