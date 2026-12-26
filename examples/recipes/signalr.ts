import { createClient, keyed, latest } from "eventradio";
import { signalR } from "eventradio/signalr";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new Error("prices.Quote: Send a finite price.");
  return raw;
}

/** Listen to the hub's Prices(symbol) stream until the caller stops it.
 * @example
 * const stop = watchPrice("NOVA", console.log);
 * stop();
 */
export function watchPrice(symbol: string, show: (price: number) => void) {
  const prices = signalR(
    "https://example.org/prices",
    { Quote: keyed(latest(price)) },
    { join: ({ key }) => ({ target: "Prices", arguments: [key], stream: true }) },
  );
  const live = createClient({ prices });
  live.events.prices.Quote(symbol).on(show);
  return live.end;
}
