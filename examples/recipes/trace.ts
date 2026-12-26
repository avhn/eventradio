import { createClient, latest } from "eventradio";
import { local } from "eventradio/local";
import { createRecorder } from "eventradio/trace";

/** Read the history of one subscription after closing the client.
 * @example
 * const history = recordPrices([21, 22]);
 * const accepted = history.rows.filter(row => row.code === "accept");
 */
export function recordPrices(prices: readonly number[]) {
  const recorder = createRecorder({ limits: { count: 100 } });
  const market = local({ price: latest(Number) });
  const client = createClient({ market: market.source }, { trace: recorder.trace });
  const stop = client.events.market.price.on(() => {});
  for (const price of prices) market.emit("price", price);
  stop();
  client.end();
  return recorder.read();
}
