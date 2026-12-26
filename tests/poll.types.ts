import { createClient, keyed, latest, type Channel } from "eventradio";
import { poll, type Answer, type PollRequest } from "eventradio/poll";

declare function ask(request: PollRequest): Promise<Answer<"count" | "label">>;
const events = { count: latest(Number), label: String };
const inbox = poll(ask, events, {
  equal(previous, next, event) {
    const name: "count" | "label" = event;
    return name === "count" && previous === next;
  },
});
const live = createClient({ inbox });
const count: Channel<number> = live.events.inbox.count;
count.on((n) => n.toFixed());
live.events.inbox.label.on((text) => text.toUpperCase());
const changes = [
  { event: "label", raw: "Inbox" },
  { event: "count", raw: 4 },
] as const;
poll(() => ({ nextMs: 10, change: changes }), events);
// @ts-expect-error Every change in the list must name a declared event.
poll(() => ({ nextMs: 10, change: changes }), { count: Number });
// @ts-expect-error The second change must include its raw input too.
const incomplete: Answer<"count"> = { nextMs: 10, change: [changes[1], { event: "count" }] };
void incomplete;
// @ts-expect-error A polling response cannot name an event outside its map.
poll(ask, { count: Number });
// @ts-expect-error A change must include its raw input.
const missing: Answer<"count"> = { nextMs: 10, change: { event: "count" } };
void missing;
// @ts-expect-error Only declared event names appear on the client.
void live.events.inbox.missing;
// @ts-expect-error The count decoder produces a number, not text.
count.on((text: string) => text.toUpperCase());
// @ts-expect-error Polling routes by name, not by key.
poll(() => ({ nextMs: 1 }), { count: keyed(Number) });
// @ts-expect-error A decoder must produce a value synchronously.
poll(() => ({ nextMs: 1 }), { count: () => Promise.resolve(1) });
// @ts-expect-error The comparison must also be synchronous.
poll(ask, events, { equal: () => Promise.resolve(true) });

const missingPage = poll(
  () => ({ nextMs: 10, change: { event: "404", raw: "gone" } }),
  { 404: String },
  {
    equal(a, b, event) {
      const name: "404" = event;
      return name === "404" && Object.is(a, b);
    },
  },
);
createClient({ missingPage }).events.missingPage[404].on((text) => text.toUpperCase());
// @ts-expect-error Numeric keys use their string representation on the wire.
poll(() => ({ nextMs: 10, change: { event: 404, raw: "gone" } }), { 404: String });
