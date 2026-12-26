import { createClient, keyed, latest, type Channel } from "eventradio";
import { tabs } from "eventradio/tabs";
import { webSocket } from "eventradio/websocket";

const feed = webSocket("wss://example.org/prices", {
  quote: keyed(latest(Number), (name: string, depth: number) => `${name}:${depth}`),
  notice: String,
});
const market = tabs(feed, { name: "market:account-42" });
const live = createClient({ market });
const price: Channel<number> = live.events.market.quote("NOVA", 2);
price.on((value) => value.toFixed());
live.events.market.notice.on((text) => text.trim());
// @ts-expect-error The account scope is required.
tabs(feed, {});
// @ts-expect-error The original key still requires both arguments.
live.events.market.quote("NOVA");
// @ts-expect-error Sharing does not add undeclared events.
void live.events.market.trade;
// @ts-expect-error The decoded price is a number.
price.on((text: string) => text.trim());
