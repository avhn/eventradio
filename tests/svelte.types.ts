import type { Readable } from "svelte/store";
import type { Channel, Connection, Health, Store } from "eventradio";
import { useEvent, useStatus, useValue, type Reading } from "eventradio/svelte";

declare const channel: Channel<{ id: string }, { total: number }>;
declare const active: Readable<typeof channel | null>;
declare const link: Store<Connection>;
declare const current: () => typeof channel | undefined;

const select = Object.assign(() => "label", { everyMs: 100 });
declare const mixed: typeof select | { everyMs: number };

function useReadings() {
  const selected: Reading<string> = useValue(current, (s) => s?.total.toFixed() ?? "?", {
    everyMs: 100,
  });
  const value: Readable<{ total: number } | undefined> = useValue(active);
  const sample: Reading<{ total: number } | undefined> = useValue(active, { everyMs: 200 });
  useValue(channel, select).current.toLowerCase();
  useValue(channel, select, select).current.toLowerCase();
  // @ts-expect-error Two type arguments describe raw state, not a selector result.
  useValue<{ id: string }, { total: number }>(channel, select);
  // @ts-expect-error A callable alternative can return a string instead of raw state.
  useValue(channel, mixed);
  // @ts-expect-error The first sample can be absent.
  void sample.current.total;
  // @ts-expect-error The interval is a number of milliseconds.
  useValue(channel, { everyMs: "200" });
  const status: Readable<Health> = useStatus(() => channel.status);
  const connection: Connection = useStatus(link).current;
  const maybe: Health | undefined = useStatus(() => current()?.status).current;
  useEvent(active, (event) => event.id.toLowerCase());
  useEvent(current, (event) => event.id.toLowerCase());
  void [selected, value, status, connection, maybe];

  // @ts-expect-error The projection is not the event.
  useEvent(channel, (event) => void event.total);
  // @ts-expect-error The first selection has no snapshot.
  useValue(current, (state) => state.total);
  // @ts-expect-error Channel values are not status stores.
  useStatus(channel.value);
  // @ts-expect-error A changing input can be absent.
  void useStatus(() => current()?.status).current.freshness;
  // @ts-expect-error Readers cannot assign to the latest selection.
  selected.current = "2";
  // @ts-expect-error A read-only store is not a writable store.
  void selected.set;
}
void useReadings;
