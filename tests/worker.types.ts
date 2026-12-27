import { createClient, keyed, latest, type Checked, type Events } from "eventradio";
import { fromWorker, serveWorker, type WorkerOptions } from "eventradio/worker";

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
// A forwarding factory written for the original signature can replace fromWorker.
function forward<const E extends Events>(
  make: () => Worker,
  events: Checked<E>,
  options?: WorkerOptions,
) {
  return fromWorker<E>(make, events, options);
}
const factory: typeof fromWorker = forward;
void factory;
declare const options: WorkerOptions;
declare const inferred: NonNullable<Parameters<typeof fromWorker>[2]>;
// Wrappers can continue to derive the original options from the function.
const original: WorkerOptions = inferred;
void original;
// A provider written for the original options still returns text.
const text: string | PromiseLike<string> | undefined = options.token?.({
  refresh: false,
  signal: new AbortController().signal,
});
void text;
// @ts-expect-error The worker's token function must resolve to text.
fromWorker(open, { price: Number }, { token: () => null });
// @ts-expect-error Credentials must be text.
fromWorker(open, { price: Number }, { token: () => 1 });
// @ts-expect-error Register a source rather than its event map.
serveWorker({ prices: { quote: Number } });
