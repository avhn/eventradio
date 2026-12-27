import { createClient, keyed, type Channel, type Decoder } from "eventradio";
import { ordered, type Order, type Position, type Replay, type Snapshot } from "eventradio/ordered";
import { testSource } from "eventradio/testing";

const decode = (raw: unknown) => ({ seq: Number(raw), after: Number(raw) - 1, name: String(raw) });
type Change = ReturnType<typeof decode>;
const snapshot = () => Promise.resolve("saved");
const readSnapshot = (raw: unknown) => ({ at: 0, state: { title: String(raw) } });
const numbered = ordered({
  mode: "dense",
  decode,
  position: (change) => change.seq,
  snapshot,
  readSnapshot: (raw) => ({ at: 0, state: { title: String(raw) } }),
  apply: (state, change) => ({ title: state.title + change.name }),
  replay: ({ key, signal, after, through, head, next, limits }) => {
    const at: Position = head ?? through ?? after ?? 0;
    return Promise.resolve({ head: at, end: at, items: [key, signal, next, limits.count] });
  },
});
const linked = ordered({
  mode: "linked",
  decode,
  position: (event) => event.seq,
  previous: (event) => event.after,
  apply: (state, event) => ({ title: state.title + event.name }),
  snapshot,
  readSnapshot,
});
const count: Order<Change, number> = {
  mode: "dense",
  decode,
  position: (event) => event.seq,
  snapshot,
  readSnapshot: (raw) => ({ at: { epoch: 1, seq: 0 }, state: Number(raw) }),
  apply: (total, event) => total + event.seq,
};
const explicit = ordered<Change, number>({
  ...count,
  apply: (state, change) => state + change.seq,
});
const increasing = ordered({ mode: "increasing", decode, position: (event) => event.seq });
const peer = testSource({ line: keyed(numbered), linked, increasing, explicit });
const client = createClient({ news: peer.source });
const line: Channel<Change, Snapshot<{ title: string }>> = client.events.news.line("news");
line.on((event) => event.seq.toFixed());
client.events.news.linked.value.getSnapshot()?.state.title.trim();
client.events.news.increasing.value.getSnapshot()?.name.trim();
client.events.news.explicit.value.getSnapshot()?.state.toFixed();
// @ts-expect-error The event is a change, not the full state.
line.on((event) => void event.title);
// @ts-expect-error The state is not a change.
void client.events.news.line("news").value.getSnapshot()?.state.seq;
// @ts-expect-error Increasing streams only publish the latest event.
void client.events.news.increasing.value.getSnapshot()?.state;
ordered({
  mode: "increasing",
  decode,
  position: (event) => event.seq,
  // @ts-expect-error Increasing streams cannot request history.
  replay: (): Promise<Replay> => Promise.resolve("expired"),
});
// @ts-expect-error Linked changes must have a predecessor.
ordered({ ...count, mode: "linked" });
// @ts-expect-error A snapshot needs a position as well as a state.
ordered({ ...count, readSnapshot: () => ({ state: 3 }) });
// @ts-expect-error The reducer cannot change the type of the snapshot.
ordered({ ...count, apply: () => "bad" });
// @ts-expect-error A seed must contain the same state type as a snapshot.
ordered({ ...count, seed: () => ({ at: 0, state: "bad" }) });
// @ts-expect-error A reducer must be synchronous.
ordered({ ...count, apply: () => Promise.resolve(12) });
// @ts-expect-error A snapshot must contain synchronous state.
ordered({ ...count, readSnapshot: () => ({ at: 0, state: Promise.resolve(12) }) });
// @ts-expect-error A decoder must check the change synchronously.
ordered({ mode: "increasing", decode: () => Promise.resolve(1), position: () => 1 });
// @ts-expect-error A string is not a sequence number.
ordered({ ...count, position: (event) => event.name });

type Unchecked = ReturnType<typeof JSON.parse>;
const unchecked = (raw: unknown): Unchecked => JSON.parse(String(raw));
declare const readUnchecked: (raw: unknown) => Snapshot<Unchecked>;
const untrusted = ordered({
  mode: "dense",
  decode: unchecked,
  // @ts-expect-error Parsing alone does not establish a sequence.
  position: (event) => Number(event.seq),
  // @ts-expect-error Size estimation also needs a validated event.
  bytes: (event) => Number(event.size),
  snapshot,
  readSnapshot: readUnchecked,
  apply(state, event) {
    // @ts-expect-error Check the event before using it.
    void event.delta;
    // @ts-expect-error Check the state before using it.
    void state.total;
    return state;
  },
});
ordered({
  mode: "linked",
  decode: unchecked,
  position: () => 1,
  // @ts-expect-error An unchecked event has no known predecessor.
  previous: (event) => Number(event.after),
  snapshot,
  readSnapshot,
  apply: (state) => state,
});
ordered({
  mode: "increasing",
  decode: unchecked,
  // @ts-expect-error Increasing mode still requires a validated event.
  position: (event) => Number(event.seq),
});
const raw = createClient({ feed: testSource({ untrusted }).source }).events.feed.untrusted;
// @ts-expect-error The listener must also validate unchecked events.
raw.on((event) => void event.seq);
// @ts-expect-error The stored state is unchecked.
void raw.value.getSnapshot()?.state.total;

function makeDecoder<T>(read: (raw: unknown) => T) {
  return (raw: unknown) => read(raw);
}
function makeReader<S>(read: (raw: unknown) => S) {
  return (raw: unknown): Snapshot<S> => ({ at: 0, state: read(raw) });
}
// A concrete factory needs no type arguments or intermediate variable.
const changeDecoder = () => makeDecoder(decode);
const titleReader = () => makeReader((raw) => ({ title: String(raw) }));
ordered({
  mode: "dense",
  decode: changeDecoder(),
  position: (event) => event.seq,
  snapshot,
  readSnapshot: titleReader(),
  apply: (state, event) => ({ title: state.title + event.name }),
});

// Give nested generic calls their own context before inferring the callbacks.
const inline = ordered({
  mode: "linked",
  decode: makeDecoder((raw) => decode(raw)) satisfies Decoder<unknown>,
  previous: (event) => event.after,
  position: (event) => event.seq,
  snapshot,
  readSnapshot: makeReader((raw) => ({ title: String(raw) })) satisfies Decoder<Snapshot<unknown>>,
  apply: (state, event) => ({ title: state.title + event.name }),
});
const direct = createClient({ feed: testSource({ inline }).source }).events.feed.inline;
direct.on((event) => event.seq.toFixed());
direct.value.getSnapshot()?.state.title.toUpperCase();
// @ts-expect-error An inline helper does not add state fields to a change.
direct.on((event) => void event.title);
// @ts-expect-error The state does not include a sequence.
void direct.value.getSnapshot()?.state.seq;

const helperDecode = makeDecoder(decode);
const helperRead = makeReader((raw) => ({ title: String(raw) }));
const withHelpers = ordered({
  mode: "linked",
  decode: helperDecode,
  previous: (event) => event.after,
  position: (event) => event.seq,
  snapshot,
  readSnapshot: helperRead,
  apply: (state, event) => ({ title: state.title + event.seq }),
});
const helperChannel = createClient({ feed: testSource({ withHelpers }).source }).events.feed
  .withHelpers;
helperChannel.on((event) => event.seq.toFixed());
helperChannel.value.getSnapshot()?.state.title.toUpperCase();
// @ts-expect-error Generic helper output does not introduce an unchecked event property.
helperChannel.on((event) => void event.title);
// @ts-expect-error The snapshot from the generic helper has no sequence field in its state.
void helperChannel.value.getSnapshot()?.state.seq;

ordered({
  mode: "dense",
  decode: makeDecoder<Change>((raw) => decode(raw)),
  position: (event) => event.seq,
  snapshot,
  readSnapshot: makeReader<{ title: string }>((raw) => ({ title: String(raw) })),
  apply: (state, event) => ({ title: state.title + event.name }),
});
