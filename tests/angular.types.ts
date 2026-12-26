import type { Injector, Signal } from "@angular/core";
import type { Channel, Connection, Health, Store } from "eventradio";
import { injectEvent, injectStatus, injectValue } from "eventradio/angular";

declare const injector: Injector;
declare const channel: Channel<{ delta: number }, { count: number }>;
declare const active: Signal<typeof channel | null>;
declare const link: Signal<Store<Connection> | undefined>;
declare const status: Signal<Store<Health>>;

injectValue(channel, { injector })() satisfies { count: number } | undefined;
injectValue(active, (value) => value?.count ?? 0, {
  injector,
  everyMs: 20,
}) satisfies Signal<number>;
injectStatus(channel.status, { injector }) satisfies Signal<Health>;
injectStatus(status) satisfies Signal<Health>;
injectStatus(link) satisfies Signal<Connection | undefined>;
injectEvent(active, (event) => event.delta.toFixed(), { injector });
// @ts-expect-error The event is not the accumulated state.
injectEvent(channel, (event) => void event.count);
// @ts-expect-error The selector receives state, not an event.
injectValue(active, (state) => void state?.delta);
// @ts-expect-error The channel can be empty before its first value.
injectValue(channel, (state) => state.count);
// @ts-expect-error The binding returns a read-only signal.
void injectValue(active).set;
// @ts-expect-error A connection signal can temporarily have no store.
void injectStatus(link)().phase;
// @ts-expect-error A channel's value is not a status.
injectStatus(channel.value);
// @ts-expect-error A plain function is not an Angular signal.
injectValue(() => channel);
