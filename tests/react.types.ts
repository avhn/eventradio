import type { Connection, Health, Store } from "eventradio";
import { useStatus } from "eventradio/react";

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
