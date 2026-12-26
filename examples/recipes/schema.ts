import { keyed, latest } from "eventradio";
import { schema } from "eventradio/schema";
import { webSocket, type SocketOptions } from "eventradio/websocket";
import { z } from "zod";

const Price = z.object({
  last: z
    .string()
    .regex(/^\d+(\.\d+)?$/)
    .transform(Number)
    .pipe(z.number()),
  currency: z.string().default("USD"),
});

/** Read a price sent as text. Each quote replaces the last one for that symbol.
 * @example
 * import { createClient } from "eventradio";
 * const live = createClient({ market: quotes() });
 * live.events.market.quote("NOVA").on(({ last, currency }) => console.log(last.toFixed(2), currency));
 * window.addEventListener("pagehide", () => live.end(), { once: true });
 */
export function quotes(options: SocketOptions = {}) {
  return webSocket("wss://prices.example/quotes", { quote: keyed(latest(schema(Price))) }, options);
}
