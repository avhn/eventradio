import { keyed, latest, type Projection } from "eventradio";
import { createHub, type HubOptions, type ServerPosition } from "eventradio/server";
import type { WebSocket } from "ws";
import { serveNotes } from "../examples/recipes/server-ws.js";

declare const peer: WebSocket;
serveNotes().connection(peer);

const events = {
  quote: keyed(latest(Number)),
  book: keyed(String, (symbol: string, levels: number) => `${symbol}:${levels}`),
  status: (value: unknown) => ({ ready: value === true }),
};
const hub = createHub<typeof events, { name: string }>({
  authorize: (user, event, key) => user.name === key && event === "quote",
});
hub.open({ send() {}, close() {} }, { name: "NOVA" });
void hub.publish("quote", "NOVA", 12);
void hub.publish("book", events.book.key("NOVA", 4), "Ready");
void hub.publish("status", { ready: true });
// @ts-expect-error A keyed channel needs its canonical key.
void hub.publish("quote", 12);
// @ts-expect-error The value must match the named event.
void hub.publish("quote", "NOVA", "12");
// @ts-expect-error A fixed event has no key.
void hub.publish("status", "NOVA", { ready: true });
// @ts-expect-error This hub has no such event.
void hub.publish("missing", "NOVA", 12);
// @ts-expect-error The decoder supplies the payload type.
void hub.publish("status", { ready: 1 });
// @ts-expect-error A different principal cannot take over this socket.
hub.open({ send() {}, close() {} }, 42);

interface Changes {
  delta: { amount: number };
}
const numbered = createHub<Changes>({ authorize: () => true, history: { epoch: 4 } });
void numbered.publish("delta", "NOVA", { amount: 5 });
// @ts-expect-error A plain payload map still checks the value against the name.
void numbered.publish("delta", "NOVA", { amount: "5" });

// A numbered client decodes the envelope, but the hub supplies its position.
type Change = { readonly at: ServerPosition; readonly data: number };
declare const order: Projection<Change, { readonly at: ServerPosition; readonly state: number }>;
const account = { delta: keyed(order), count: order };
const ledger = createHub<typeof account>({ authorize: () => true, history: { epoch: 3 } });
void ledger.publish("delta", account.delta.key("NOVA"), 25);
void ledger.publish("count", 1);
// @ts-expect-error A numbered publication cannot choose its own position.
void ledger.publish("delta", "NOVA", { at: { epoch: 2, seq: 8 }, data: 25 });
// @ts-expect-error A keyed change requires its key.
void ledger.publish("delta", 25);
const enabled: HubOptions<string> = { authorize: () => true, history: { epoch: 3 } };
const annotated = createHub<typeof account, string>(enabled);
void annotated.publish("delta", "NOVA", 17);
// @ts-expect-error Annotating the options cannot transfer numbering to the publisher.
void annotated.publish("delta", "NOVA", { at: { epoch: 4, seq: 5 }, data: 17 });
declare const uncertain: HubOptions<string>;
// @ts-expect-error Check whether history is enabled before choosing a publication shape.
createHub<typeof account, string>(uncertain);
if (uncertain.history) void createHub<typeof account, string>(uncertain).publish("count", 17);
const disabled: HubOptions<string> = { authorize: () => true };
const direct = createHub<typeof account, string>(disabled);
void direct.publish("count", { at: { epoch: 2, seq: 8 }, data: 25 });
// @ts-expect-error Without history the application supplies the whole change.
void direct.publish("count", 25);
