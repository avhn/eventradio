import { createClient, type Stop, type Store } from "eventradio";
import { fromStore } from "eventradio/store";
import { same } from "./check.js";

let count = 3;
const readers = new Set<Stop>();
const store: Store<number> = {
  getSnapshot: () => count,
  subscribe(read) {
    readers.add(read);
    return () => {
      readers.delete(read);
    };
  },
};
const live = createClient({ cart: fromStore(store) });
let seen = 0;
const update = live.events.cart.update;
update.on((n) => (seen = n));
try {
  same(update.value.getSnapshot(), 3);
  count++;
  for (const read of readers) read();
  same(seen, 4);
  same(update.value.getSnapshot(), 4);
} finally {
  live.end();
}
same(readers.size, 0);
