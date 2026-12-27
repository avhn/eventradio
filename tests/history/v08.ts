import { createClient, keyed, latest } from "eventradio";
import { fakeClock } from "eventradio/testing";
import { webSocket } from "eventradio/websocket";
import { same } from "./check.js";
import { Peer } from "./socket.js";

const peer = new Peer();
const clock = fakeClock();
const feed = webSocket(
  "wss://example.org/live",
  { quote: keyed(latest(Number)) },
  { make: () => peer },
);
const live = createClient({ feed }, { clock });
const lookup = live.events.feed.quote;
const quote = lookup("NOVA");
let seen = -1;
quote.on((n) => (seen = n));
try {
  same(lookup("NOVA"), quote);
  peer.open();
  peer.message('{"type":"quote","key":"NOVA","data":4}');
  same(seen, 4);
  same(quote.value.getSnapshot(), 4);
} finally {
  live.end();
}
same(clock.pending(), 0);
