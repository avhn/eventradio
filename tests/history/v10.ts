import { createClient, latest, type Channel } from "eventradio";
import { poll, type Answer } from "eventradio/poll";
import { useValue } from "eventradio/react";
import { fakeClock } from "eventradio/testing";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { same } from "./check.js";

const cursors: (string | undefined)[] = [];
const clock = fakeClock();
const inbox = poll(
  ({ cursor }): Answer<"unread"> => {
    cursors.push(cursor);
    const n = cursors.length;
    return { nextMs: 5000, cursor: String(n), change: { event: "unread", raw: n } };
  },
  { unread: latest(Number) },
);
const live = createClient({ inbox }, { clock });
const { unread } = live.events.inbox;
// Sampling needs no selector. The result keeps the type of the channel.
function Badge({ count }: { count: Channel<number> }) {
  const n: number | undefined = useValue(count, { everyMs: 200 });
  return createElement("b", null, n?.toFixed() ?? "none");
}
let sum = 0;
unread.on((n) => (sum += n));
const settle = async () => {
  for (let i = 0; i < 10; i++) await Promise.resolve();
};
try {
  same(renderToStaticMarkup(createElement(Badge, { count: unread })), "<b>none</b>");
  await settle();
  clock.advance(5000);
  await settle();
  same(sum, 3);
  same(cursors.join(), ",1");
  same(unread.status.getSnapshot().freshness, "current");
} finally {
  live.end();
}
same(clock.pending(), 0);
