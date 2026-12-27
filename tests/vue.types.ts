import { computed, ref, shallowRef, type ShallowRef } from "vue";
import type { Channel, Connection, Health, Store } from "eventradio";
import * as radio from "eventradio/vue";

declare const price: Channel<{ last: number }, { total: number }>;
declare const connection: Store<Connection>;
const channel = shallowRef<typeof price | null>(null);
const health: Readonly<ShallowRef<Health>> = radio.useStatus(price.status);
const link: Readonly<ShallowRef<Connection>> = radio.useStatus(computed(() => connection));
const state: Readonly<ShallowRef<{ total: number } | undefined>> = radio.useValue(ref(price));
const sample: typeof state = radio.useValue(channel, { everyMs: 200 });
const select = Object.assign(() => "label", { everyMs: 100 });
declare const mixed: typeof select | { everyMs: number };
radio.useValue(price, select).value.toLowerCase();
radio.useValue(price, select, select).value.toLowerCase();
// @ts-expect-error Two type arguments describe raw state, not a selector result.
radio.useValue<{ last: number }, { total: number }>(price, select);
// @ts-expect-error A callable alternative can return a string instead of raw state.
radio.useValue(price, mixed);
// @ts-expect-error The first sample can be absent.
void sample.value.total;
// @ts-expect-error The interval is a number of milliseconds.
radio.useValue(price, { everyMs: "200" });
const label: Readonly<ShallowRef<string>> = radio.useValue(
  channel,
  (v) => v?.total.toFixed() ?? "?",
);
const selected = radio.useValue(
  () => channel.value,
  (v) => v?.total ?? 0,
  { everyMs: 50 },
);
const optional = radio.useStatus(() => channel.value?.status);
radio.useEvent(channel, (event) => event.last.toFixed());
radio.useEvent(
  () => price,
  (event) => event.last.toFixed(),
);
void [state.value, link.value.failures, label.value, health.value.freshness];
selected.value.toFixed();
optional.value?.freshness.toLowerCase();
// @ts-expect-error The store is absent between logins.
void optional.value.phase;
// @ts-expect-error The selector sees a snapshot, not the event.
radio.useValue(channel, (v) => void v?.last);
// @ts-expect-error The handler sees the event, not the snapshot.
radio.useEvent(channel, (event) => void event.total);
// @ts-expect-error This channel does not deliver strings.
radio.useEvent(price, (event: string) => event.toUpperCase());
// @ts-expect-error Value stores are not status stores.
radio.useStatus(price.value);
// @ts-expect-error Results cannot be overwritten by the reader.
selected.value = 42;
// @ts-expect-error Status refs are readonly too.
radio.useStatus(price.status).value = health.value;
// @ts-expect-error The interval is a number of milliseconds.
radio.useValue(price, (v) => v, { everyMs: "100" });
