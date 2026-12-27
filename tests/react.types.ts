import type { Channel, Connection, Health, Store } from "eventradio";
import { useStatus, useValue } from "eventradio/react";

const select = Object.assign((n: number | undefined) => String(n), { everyMs: 100 });
declare const mixed: typeof select | { everyMs: number };

export function useValueTypes(channel: Channel<string, number> | null) {
  const original: Parameters<typeof useValue<string, number>> = [channel];
  const oneArgument: 1 = original.length;
  const sampled: number | undefined = useValue(channel, { everyMs: 200 });
  const label: string = useValue(channel, select);
  useValue(channel, select, select).toLowerCase();
  // @ts-expect-error Two type arguments describe raw state, not a selector result.
  useValue<string, number>(channel, select);
  // @ts-expect-error A callable alternative can return a string instead of raw state.
  useValue(channel, mixed);
  // @ts-expect-error The interval is a number of milliseconds.
  useValue(channel, { everyMs: "200" });
  // @ts-expect-error The first sample can be absent.
  useValue(channel, { everyMs: 200 }).toFixed();
  return { sampled, label, oneArgument };
}

export function useStatusTypes(status: Store<Health>, maybe: Store<Health> | undefined) {
  const present: Health = useStatus(status);
  const absent: Health | undefined = useStatus(maybe);
  // @ts-expect-error An optional store can return undefined.
  const alwaysPresent: Health = useStatus(maybe);
  return { present, absent, alwaysPresent };
}

export function readDerivedStatus(
  status: ReturnType<typeof useStatus>,
): (Connection | Health)["phase"] {
  return status.phase;
}
