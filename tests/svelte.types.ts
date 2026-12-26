import type { Readable } from "svelte/store";
import type { Channel, Connection, Health, Store } from "eventradio";
import { useEvent, useStatus, useValue, type Reading } from "eventradio/svelte";

declare const channel: Channel<{ id: string }, { total: number }>;
declare const active: Readable<typeof channel | null>;
declare const link: Store<Connection>;
declare const current: () => typeof channel | undefined;

function useReadings() {
  const selected: Reading<string> = useValue(current, (s) => s?.total.toFixed() ?? "?", {
    everyMs: 100,
  });
  const value: Readable<{ total: number } | undefined> = useValue(active);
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
