import { keyed, latest } from "eventradio";
import { channels, webSocket } from "eventradio/websocket";
import { serveWorker } from "eventradio/worker";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new TypeError("market.quote: Send a finite number as data.");
  return raw;
}

// This server uses 4401 to request fresh credentials and 4403 to refuse access.
serveWorker({
  market: (token) =>
    webSocket(
      async () => ({
        url: "wss://example.org/market",
        login: JSON.stringify({ login: await token() }),
      }),
      { quote: keyed(latest(price)) },
      {
        protocol: channels,
        close: (code) => (code === 4401 ? "refresh" : code === 4403 ? "refused" : "retry"),
      },
    ),
});
