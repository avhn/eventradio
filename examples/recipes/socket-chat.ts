import type { Decision } from "eventradio";
import { socketIO, type SocketProtocol } from "eventradio/socket-io";
import { io } from "socket.io-client";

function message(raw: unknown) {
  if (typeof raw !== "string") throw new Error("chat.message: Send a line of text.");
  return raw;
}

function decision(data: unknown): Decision {
  if (data && typeof data === "object" && "code" in data) {
    if (data.code === "TOKEN_EXPIRED") return "refresh";
    if (data.code === "SESSION_REVOKED") return "refused";
  }
  return "retry";
}

const session: SocketProtocol = {
  waitForReady: true,
  read([event, data]) {
    if (event === "session.ready") return { type: "ready" };
    if (event === "session.error") return { type: "fail", how: decision(data) };
    if (event === "message") return { event, data };
  },
};

/** Read a token for each attempt. The server can reject it during login or just before closing.
 * @example
 * const live = createClient({ chat: chat(() => Promise.resolve("example")) });
 * live.events.chat.message.on(console.log);
 */
export function chat(
  token: (signal: AbortSignal, refresh: boolean) => Promise<string | null>,
  make = io,
) {
  return socketIO(
    async ({ signal, refresh }) => {
      const value = await token(signal, refresh);
      if (signal.aborted || value === null) return "refused";
      return make("https://town.example/chat", {
        forceNew: true,
        autoConnect: false,
        auth: { token: value },
      });
    },
    { message },
    {
      protocol: session,
      classify: (reason) => (typeof reason === "string" ? "retry" : decision(reason.data)),
    },
  );
}
