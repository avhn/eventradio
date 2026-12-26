import { createClient, keyed, latest, type Session } from "eventradio";
import { tabs } from "eventradio/tabs";
import { channels, webSocket } from "eventradio/websocket";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new TypeError("market.quote: Send a finite number as data.");
  return raw;
}

/** Call this in each tab. End the previous login before sharing a feed for another account.
 * Use a nonsecret account identifier. Other scripts on the same origin can read the feed.
 * @example
 * const first = sharedPrices(undefined, "account-42", "wss://example.org/prices");
 * first.events.market.quote("NOVA").on(console.log);
 * const second = sharedPrices(first, "account-81", "wss://example.org/prices");
 * second.end();
 */
export function sharedPrices(previous: Session | undefined, account: string, endpoint: string) {
  previous?.end();
  const prices = webSocket(endpoint, { quote: keyed(latest(price)) }, { protocol: channels });
  const market = tabs(prices, { name: `prices:${account}` });
  return createClient({ market });
}
