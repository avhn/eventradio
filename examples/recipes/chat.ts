import { webSocket, type Protocol, type SocketOptions } from "eventradio/websocket";

function message(raw: unknown) {
  if (typeof raw !== "string") throw new Error("chat.message: Send a line of text.");
  return raw;
}

const session: Protocol = {
  waitForReady: true,
  read(frame) {
    if (frame === "session.ready") return { type: "ready" };
    if (frame === "TOKEN_EXPIRED") return { type: "fail", how: "refresh" };
    if (frame === "SESSION_REVOKED") return { type: "fail", how: "refused" };
    return { event: "message", data: frame };
  },
};

/** Get a token for each connection. Return null once the user has to sign in again.
 * @example
 * const live = createClient({ chat: chat(async () => "example") });
 * live.events.chat.message.on(console.log);
 */
export function chat(
  token: (signal: AbortSignal, refresh: boolean) => Promise<string | null>,
  options: SocketOptions = {},
) {
  return webSocket(
    async ({ signal, refresh }) => {
      const login = await token(signal, refresh);
      if (login === null) return "refused";
      return { url: "wss://chat.example/session", login: JSON.stringify({ login }) };
    },
    { message },
    { ...options, protocol: session },
  );
}
