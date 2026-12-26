import { QueryClient } from "@tanstack/query-core";
import type { Channel, Stop } from "eventradio";
import { refetch, type QueryClient as Cache, type QueryKey } from "eventradio/query";

declare const change: Channel<{ revision: number }, { total: number }>;
const cache: Cache = new QueryClient();
const key: QueryKey = ["mail", 42, true, null];
const stop: Stop = refetch(change, cache, key, { when: (event) => event.revision > 12 });
stop();
// @ts-expect-error A revision notice has no total, even when the channel holds one.
refetch(change, cache, key, { when: (event) => event.total > 0 });
interface Filter {
  status: "open" | "closed";
}
declare const filter: Filter;
refetch(change, cache, ["orders", { ...filter }]);
const filters = {
  page: 2,
  status: "open",
  extra: undefined,
  flags: [false, { id: null }],
} as const;
refetch(change, new QueryClient(), ["orders", filters], { exact: true });
refetch(change, cache, ["orders"], { exact: false });
// @ts-expect-error Only plain JSON belongs in a key, not objects with their own serializer.
refetch(change, cache, ["mail", { since: new Date() }]);
// @ts-expect-error Undefined may be omitted from an object, not from an array.
refetch(change, cache, ["mail", [undefined]]);
// @ts-expect-error A nested function is not data.
refetch(change, cache, ["mail", { filter: () => true }]);
// @ts-expect-error Exact matching takes a boolean.
refetch(change, cache, key, { exact: "yes" });
// @ts-expect-error A predicate decides immediately.
refetch(change, cache, key, { when: () => Promise.resolve(true) });
// @ts-expect-error An invalidation without a promise cannot release the physical slot.
refetch(change, { getQueryCache: () => ({ findAll: () => [] }), invalidateQueries() {} }, key);
