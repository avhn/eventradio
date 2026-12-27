import { createClient } from "eventradio";
import { graphql, subscription } from "eventradio/graphql";
import { fakeClock } from "eventradio/testing";
import { same } from "./check.js";
import { Peer } from "./socket.js";

function frame(data: unknown) {
  if (typeof data !== "string") throw new Error("Expected a GraphQL text frame.");
  const body: unknown = JSON.parse(data);
  if (!body || typeof body !== "object" || !("type" in body)) {
    throw new Error("Expected a GraphQL frame type.");
  }
  return { type: body.type, id: "id" in body ? body.id : undefined };
}

const clock = fakeClock();
const peer = new Peer();
const feed = graphql(
  "wss://example.org/graphql",
  {
    count: subscription("subscription { count }", {
      decode: (raw) => Number((raw as { count: number }).count),
    }),
  },
  { make: () => peer },
);
const live = createClient({ feed }, { clock });
let seen = "";
live.events.feed.count.on((n) => (seen = n.toFixed()));
try {
  peer.open();
  same(frame(peer.sent[0]).type, "connection_init");
  peer.message('{"type":"connection_ack"}');
  const subscribe = frame(peer.sent[1]);
  same(subscribe.type, "subscribe");
  peer.message(JSON.stringify({ type: "next", id: subscribe.id, payload: { data: { count: 8 } } }));
  same(seen, "8");
} finally {
  live.end();
}
same(clock.pending(), 0);
