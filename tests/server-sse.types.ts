import { latest, type Keyed } from "eventradio";
import { createHub, type ServerPosition } from "eventradio/server";
import { createStream, type StreamServerOptions } from "eventradio/server/sse";
import { sse } from "eventradio/sse";
import { events as shared } from "./server-events.js";

const events = { count: latest(Number), note: String };
const feed = createStream<typeof events>();
sse("https://example.org/feed", events);
const position: ServerPosition = feed.publish("count", 1);
feed.publish("note", "ready");
feed.replay(position);
feed.snapshot((at) => at.seq).state.toFixed();
// @ts-expect-error The state must belong to this cut, not a later promise.
feed.snapshot((at) => Promise.resolve(at.seq));
// @ts-expect-error Only the stream may publish an expiry notice.
createStream<{ note: string; expired: string }>().publish("expired", "spoofed");
feed.respond(new Request("https://example.org/feed"), (name) => name === "note");
feed.respond(new Request("https://example.org/feed"), (name, value) =>
  name === "count" ? value > 0 : value.startsWith("public"),
);
// @ts-expect-error The server cannot send an undeclared event.
feed.publish("missing", 2);
// @ts-expect-error A count is not a string.
feed.publish("count", "2");
declare const name: keyof typeof events;
// @ts-expect-error The name and value must agree even when the name is not a literal.
feed.publish(name, 42);

interface Messages {
  note: { readonly title: string };
}
const notes = createStream<Messages>();
notes.publish("note", { title: "Ready" });
// @ts-expect-error An object payload still needs its title.
notes.publish("note", {});

const history = { epoch: 3 };
const hub = createHub<typeof shared>({ history, authorize: () => true });
const stream = createStream<typeof shared>({ history });
void hub.publish("delta", 25);
stream.publish("delta", 25);
stream.respond(new Request("https://example.org/feed"), (_, amount) => amount > 0);
const change = { at: { epoch: 3, seq: 1 }, data: 25 };
// @ts-expect-error Both servers assign the position, not the publisher.
stream.publish("delta", change);
// @ts-expect-error The event map still checks the original payload.
stream.publish("delta", "25");
const direct = createStream<typeof shared>();
direct.publish("delta", change);
// @ts-expect-error Without history the client expects a complete change from the publisher.
direct.publish("delta", 25);
type KeyedEvents = { quote: Keyed<[string], typeof Number> };
// @ts-expect-error The SSE source cannot subscribe to keyed channels.
createStream<KeyedEvents>().publish("quote", 1);
const enabled: StreamServerOptions = { history };
createStream<typeof shared>(enabled).publish("delta", 12);
declare const uncertain: StreamServerOptions;
// @ts-expect-error Check for history before choosing the payload to publish.
createStream<typeof shared>(uncertain);
// @ts-expect-error A numbered stream needs a restart epoch, just like a hub.
createStream<typeof shared>({ history: { count: 32 } });
