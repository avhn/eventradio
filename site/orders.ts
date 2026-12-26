import { QueryClient, QueryObserver } from "@tanstack/query-core";
import { createClient } from "eventradio";
import { local } from "eventradio/local";
import { refetch } from "eventradio/query";

/** Count the changes that reach the listener and the reads that reach the local server.
 * @example
 * const list = orders(console.log, console.log);
 * list.send();
 * list.stop();
 */
export function orders(
  changed: (events: number) => void,
  read: (count: number, refetches: number) => void,
) {
  const bus = local({ placed: Number });
  const live = createClient({ orders: bus.source });
  const { placed } = live.events.orders;
  let total = 0;
  let events = 0;
  placed.on(() => changed(++events));

  const cache = new QueryClient();
  const key = ["orders"];
  let reads = 0;
  const list = new QueryObserver(cache, {
    queryKey: key,
    // Let the first ready signal do the initial read. Count only subsequent reads as refetches.
    initialData: 0,
    staleTime: Infinity,
    gcTime: Infinity,
    networkMode: "always",
    queryFn() {
      reads++;
      return total;
    },
  });
  const unwatch = list.subscribe(({ data, fetchStatus }) => {
    if (reads && fetchStatus === "idle" && data !== undefined) read(data, reads - 1);
  });
  refetch(placed, cache, key, { batchMs: 500, spreadMs: 0 });
  return {
    send: () => {
      for (let i = 0; i < 10; i++) bus.emit("placed", ++total);
    },
    stop: () => {
      live.end();
      unwatch();
    },
  };
}
