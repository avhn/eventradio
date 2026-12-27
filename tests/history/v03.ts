import { createClient } from "eventradio";
import { local } from "eventradio/local";
import { ordered } from "eventradio/ordered";
import { same } from "./check.js";

const bus = local({
  sequence: ordered({ mode: "increasing", decode: Number, position: (n) => n }),
});
const live = createClient({ feed: bus.source });
const sequence = live.events.feed.sequence;
const seen: number[] = [];
sequence.on((n) => seen.push(n));
try {
  for (const n of [1, 1, 3, 2]) bus.emit("sequence", n);
  same(seen.join(","), "1,3");
  same(sequence.value.getSnapshot(), 3);
} finally {
  live.end();
}
