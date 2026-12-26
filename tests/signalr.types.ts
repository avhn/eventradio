import { createClient, keyed } from "eventradio";
import { signalR, type HubCall, type SignalROptions } from "eventradio/signalr";

const call: HubCall = { target: "Join", arguments: ["red"] };
const options: SignalROptions = {
  accessToken: ({ signal, refresh }) =>
    Promise.resolve(signal.aborted ? null : refresh ? "new" : "first"),
  join: ({ event, key }) =>
    event === "Count" ? { target: event, arguments: [key], stream: true } : call,
};
const prices = signalR("wss://example.org/hub", { Quote: Number, Count: keyed(Number) }, options);
const live = createClient({ prices });
live.events.prices.Quote.on((price) => price.toFixed());
live.events.prices.Count("red").on((count) => count.toFixed());
// @ts-expect-error Only configured client targets are events.
void live.events.prices.Join;
// @ts-expect-error A keyed stream needs its key.
live.events.prices.Count();
// @ts-expect-error The decoder returns a number.
live.events.prices.Count("red").on((value: string) => value.toUpperCase());
// @ts-expect-error The event decoder must be synchronous.
signalR("wss://example.org", { Bad: () => Promise.resolve(1) });
// @ts-expect-error Calls must name a method on the hub.
signalR("wss://example.org", { Count: Number }, { join: () => ({ stream: true }) });
