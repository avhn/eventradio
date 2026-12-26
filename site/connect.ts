import { keyed, latest } from "eventradio";
import { webSocket, type SocketOptions } from "eventradio/websocket";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw)) {
    throw new Error("Send a finite price.");
  }
  return raw;
}

// This server asks for a new token with close code 4401.
export function prices(
  token: (refresh: boolean, signal: AbortSignal) => Promise<string>,
  options: SocketOptions = {},
) {
  return webSocket(
    async ({ refresh, signal }) => ({
      url: "wss://desk.example/prices",
      login: await token(refresh, signal),
    }),
    { quote: keyed(latest(price)) },
    {
      ...options,
      close(code) {
        return code === 4401 ? "refresh" : "retry";
      },
    },
  );
}
