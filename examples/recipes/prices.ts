import { keyed, latest, type Channel } from "eventradio";
import { webSocket, type Frame, type Protocol, type SocketOptions } from "eventradio/websocket";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new Error("prices.quote: Send a finite price.");
  return raw;
}

function table(raw: unknown): raw is Record<string, unknown> {
  return !!raw && typeof raw === "object" && !Array.isArray(raw);
}

// Check the whole snapshot before allowing joins, even when nobody watches the snapshot itself.
class Snapshot {
  readonly prices: Record<string, number>;

  constructor(raw: unknown) {
    if (!table(raw)) throw new Error("prices.snapshot: Send a price for each symbol.");
    this.prices = Object.fromEntries(
      Object.entries(raw).map(([key, value]) => [key, price(value)]),
    );
  }
}

function snapshot(raw: unknown) {
  if (!(raw instanceof Snapshot)) throw new Error("prices.snapshot: Check the initial price list.");
  return raw.prices;
}

function read(frame: Frame) {
  if (typeof frame !== "string") throw new Error("prices.quote: Send JSON text.");
  const row: unknown = JSON.parse(frame);
  if (!table(row)) throw new Error("prices.quote: Send prices by symbol.");
  return row;
}

// First {"snapshot":{"NOVA":12}}, then changes such as {"NOVA":13,"LIME":8}.
const rooms: Protocol = {
  hello: () => ["snapshot"],
  waitForReady: true,
  join: ({ key }) => key,
  heartbeat: { everyMs: 10000, frame: () => "ping" },
  read(frame) {
    if (frame === "pong") return { type: "pong" };
    const row = read(frame);
    if ("snapshot" in row)
      return [{ event: "snapshot", data: new Snapshot(row.snapshot) }, { type: "ready" }];
    return Object.entries(row).map(([key, data]) => ({ event: "quote", key, data }));
  },
};

/** Read the first prices before joining rooms. This server has no way to leave one.
 * @example
 * const live = createClient({ prices: prices() });
 * live.events.prices.snapshot.on(console.log);
 * live.events.prices.quote("NOVA").on(console.log);
 */
export function prices(options: SocketOptions = {}) {
  return webSocket(
    "wss://prices.example/rooms",
    {
      snapshot: latest(snapshot),
      quote: keyed(latest(price)),
    },
    { ...options, protocol: rooms },
  );
}

/** Show each opening price and the changes that follow it. Hide the price after a loss.
 * @example
 * const { quote, snapshot } = createClient({ prices: prices() }).events.prices;
 * const stop = watchPrice("NOVA", quote("NOVA"), snapshot, console.log);
 */
export function watchPrice(
  symbol: string,
  quote: Channel<number>,
  snapshot: Channel<Record<string, number>>,
  show: (value: number | undefined) => void,
) {
  const status = quote.status.getSnapshot();
  let losses = status.losses;
  show(status.freshness === "current" ? quote.value.getSnapshot() : undefined);
  const stopStatus = quote.status.subscribe(() => {
    const next = quote.status.getSnapshot().losses;
    if (next === losses) return;
    losses = next;
    show(undefined);
  });
  // Only a new list can supply a baseline. A late subscriber waits for the next quote.
  const stopList = snapshot.on((row) => show(Object.hasOwn(row, symbol) ? row[symbol] : undefined));
  const stopQuote = quote.on(show);
  return () => {
    stopStatus();
    stopQuote();
    stopList();
  };
}
