import { keyed, latest } from "eventradio";
import { socketIO, type SocketProtocol } from "eventradio/socket-io";
import { io } from "socket.io-client";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new Error("prices.quote: Send a finite price.");
  return raw;
}

function quotes(raw: unknown, initial: boolean) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw))
    throw new Error("prices.quote: Send prices by symbol.");
  return Object.entries(raw).map(([key, data]: [string, unknown]) => {
    if (initial) price(data); // Check the whole list before any room can join.
    return { event: "quote", key, data };
  });
}

const rooms: SocketProtocol = {
  hello: () => [["snapshot"]],
  waitForReady: true,
  join: ({ key }) => (key === undefined ? undefined : [key]),
  heartbeat: { everyMs: 10000, frame: () => ["ping"], confirms: true },
  read([name, data]) {
    const initial = name === "snapshot";
    const changes = quotes(data, initial);
    return initial ? [...changes, { type: "ready" }] : changes;
  },
};

/** Ask for the full price list before joining rooms. This server has no leave message.
 * @example
 * const live = createClient({ prices: prices() });
 * live.events.prices.quote("NOVA").on(console.log);
 */
export function prices(make = io) {
  return socketIO(
    () => make("https://market.example/prices", { forceNew: true, autoConnect: false }),
    { quote: keyed(latest(price)) },
    { protocol: rooms },
  );
}
