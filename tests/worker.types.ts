import { createClient, keyed, latest } from "eventradio";
import { fromWorker, serveWorker } from "eventradio/worker";

declare const open: () => Worker;
const prices = fromWorker(
  open,
  { quote: keyed(latest(Number)) },
  { token: ({ signal, refresh }) => (signal.aborted || refresh ? "new" : "old") },
);
const live = createClient({ prices });
live.events.prices.quote("A").on((price) => price.toFixed());
// @ts-expect-error Only the configured events are available.
void live.events.prices.trade;
// @ts-expect-error The key must be a string.
live.events.prices.quote(3);
// @ts-expect-error The listener receives a number.
live.events.prices.quote("A").on((_price: string) => {});
// @ts-expect-error A worker does not make asynchronous decoders safe.
fromWorker(open, { price: () => Promise.resolve(1) });
// @ts-expect-error Credentials must be text.
fromWorker(open, { price: Number }, { token: () => 1 });
// @ts-expect-error Register a source rather than its event map.
serveWorker({ prices: { quote: Number } });
