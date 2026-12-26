import {
  createClient,
  type Channel,
  type Projection,
  type Source,
  type Stop,
  type Store,
} from "eventradio";
import { fromStore } from "eventradio/store";

declare const store: Store<{ readonly count: number }>;
declare const source: {
  getSnapshot(): { status: string };
  on(event: "sample" | "health", notify: Stop): Stop;
};
const live = createClient({
  raw: fromStore(store),
  label: fromStore(store, { decode: (s) => s.count.toFixed(), current: (s) => !!s.trim() }),
  health: fromStore(source, { events: ["sample", "health"], current: (s) => s.status === "ok" }),
});
const channel: Channel<string> = live.events.label.update;
channel.on((label) => label.toUpperCase());
live.events.raw.update.on((s) => s.count.toFixed());
live.events.health.update.value.getSnapshot()?.status.toLowerCase();
// @ts-expect-error The decoder produces a string, not the original snapshot.
channel.on((s) => void s.count);
// @ts-expect-error Only update is exposed.
void live.events.health.sample;
// @ts-expect-error Named events require a listener for that name.
fromStore(source, { events: ["missing"] });
// @ts-expect-error Name at least one signal when the store has no subscribe.
fromStore(source);
// @ts-expect-error A health check must test the actual value.
fromStore(store, { current: (value: string) => !!value });
// @ts-expect-error The decoder cannot return a promise.
fromStore(store, { decode: (s) => Promise.resolve(s.count) });
// @ts-expect-error The decoder must return a value.
fromStore(store, { decode: () => {} });
// @ts-expect-error An absent snapshot is not a sample.
fromStore({ getSnapshot: () => undefined, subscribe: store.subscribe });
// @ts-expect-error The store must return a way to detach.
fromStore({ getSnapshot: () => 1, subscribe() {} });

const label = (s: { count: number }) => s.count.toFixed();
const status = (s: { status: string }) => s.status;
const transformed = createClient({
  inline: fromStore(store, {
    current: (text) => text.length > 0,
    decode: (s: { count: number }) => s.count.toFixed(),
  }),
  first: fromStore(store, { current: (text) => !!text.trim(), decode: label }),
  second: fromStore(source, {
    events: ["sample"],
    current: (text) => !!text.trim(),
    decode: status,
  }),
  third: fromStore(source, {
    events: ["health"],
    decode: (s) => s.status,
    current: (text) => !!text.trim(),
  }),
});
const inline: Channel<string> = transformed.events.inline.update;
inline.on((text) => text.toUpperCase());
transformed.events.first.update.on((text) => text.toUpperCase());
transformed.events.second.update.on((text) => text.toUpperCase());
transformed.events.third.update.on((text) => text.toUpperCase());
// @ts-expect-error Context alone cannot transform a store.
const wrong: Source<{ readonly update: Projection<string, string> }> = fromStore(store);
void wrong;
// @ts-expect-error An explicit transformation needs a decoder.
fromStore<{ readonly count: number }, string>(store);
// @ts-expect-error Named signals cannot transform a value on their own.
fromStore<{ status: string }, "sample", string>(source, { events: ["sample"] });

// @ts-expect-error A current predicate must test the transformed value.
fromStore(store, { current: (n: number) => n > 0, decode: label });
