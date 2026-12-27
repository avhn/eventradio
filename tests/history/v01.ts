import { createClient, latest } from "eventradio";
import { local } from "eventradio/local";
import { fakeClock } from "eventradio/testing";
import { same } from "./check.js";

const clock = fakeClock();
const bus = local({ count: latest(Number) });
const live = createClient({ desk: bus.source }, { clock });
const count = live.events.desk.count;
let formatted = "";
const stop = count.on((n) => (formatted = n.toFixed(1)));
try {
  // @ts-expect-error The original local emitter only accepted numeric counts.
  const invalid: Parameters<typeof bus.emit>[1] = "three";
  void invalid;
  bus.emit("count", 3);
  same(formatted, "3.0");
  same(count.value.getSnapshot(), 3);
  same(count.status.getSnapshot().freshness, "current");
  stop();
  bus.emit("count", 9);
  same(formatted, "3.0");
} finally {
  live.end();
}
same(clock.pending(), 0);
