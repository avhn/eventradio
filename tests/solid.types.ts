import type { Channel, Connection, Health, Store } from "eventradio";
import { createEvent, createStatus, createValue } from "eventradio/solid";
import type { Accessor } from "solid-js";

type Quote = Channel<{ readonly change: number }, { readonly last: number }>;
declare const price: Quote;
declare const selected: Accessor<Quote | null | undefined>;
declare const connection: Store<Connection>;

const reading: Accessor<{ readonly last: number } | undefined> = createValue(price);
const label: Accessor<string> = createValue(selected, (value) => value?.last.toFixed() ?? "?", {
  everyMs: 100,
});
const health: Accessor<Health> = createStatus(() => price.status);
const link: Accessor<Connection> = createStatus(connection);
const optional: Accessor<Health | undefined> = createStatus(() => selected()?.status);
createEvent(selected, (event) => event.change.toFixed());
createEvent(price, (event) => void event.change);
createStatus(() => null);
createValue(undefined);
createEvent(null, () => {});
void [reading, label, health, link, optional];

// @ts-expect-error The event is not the projected value.
createEvent(selected, (event) => void event.last);
// @ts-expect-error The selector reads the projected value, not the event.
createValue(selected, (value) => void value?.change);
// @ts-expect-error The first value may be missing even with a fixed channel.
createValue(price, (value) => value.last);
// @ts-expect-error An absent store produces an absent status.
void createStatus(() => selected()?.status)().freshness;
// @ts-expect-error A connection has no freshness.
void createStatus(connection)().freshness;
// @ts-expect-error The value is not a status.
createStatus(price.value);
// @ts-expect-error The interval is a number of milliseconds.
createValue(price, (value) => value, { everyMs: "100" });
