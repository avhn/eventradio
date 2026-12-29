import {
  createClient,
  keyed,
  latest,
  source,
  type Adapter,
  type Channel,
  type Checked,
  type Events,
  type Lifecycle,
  type Projection,
  type Rule,
  type Source,
} from "eventradio";
import { local } from "eventradio/local";
import { testSource } from "eventradio/testing";
import { checkAdapter, type Harness } from "eventradio/testing/contract";
import type { Packet, Protocol } from "eventradio/websocket";

function price(raw: unknown) {
  return { last: Number(raw) };
}

export function checkLifecycle(fixture: Harness) {
  const lifecycle: Lifecycle = ({ pause, resume, wake }) => {
    pause();
    resume();
    wake();
    return () => {};
  };
  const live = createClient({ feed: fixture.source }, { lifecycle });
  live.events.feed.sample.on((n) => n.toFixed());
  // @ts-expect-error A lifecycle must return a cleanup function.
  createClient({}, { lifecycle: ({ pause }) => pause() });
  checkAdapter((clock) => {
    clock.advance(0);
    return fixture;
  });
  // @ts-expect-error Conformance samples must decode to numbers.
  checkAdapter(() => ({ ...fixture, source: local({ sample: String }).source }));
}

// The checks belong to consumers, not just calls inside the package.
export function checkTypes(adapter: Adapter, paired: Projection<number, { total: number }>) {
  // @ts-expect-error A refusal is a control packet, never an event with data.
  const invalid = { type: "fail", how: "refused", data: "no access" } satisfies Packet;
  void invalid;
  const errors = local({ 404: String });
  errors.emit("404", "missing");
  errors.raw("404", "gone");
  const maybe = local({ n: (raw: unknown) => (typeof raw === "number" ? raw : undefined) });
  // @ts-expect-error Undefined is reserved even when a decoder can return it.
  maybe.emit("n", undefined);
  // @ts-expect-error A promised result is not a synchronous event.
  local({ invalid: () => Promise.resolve(1) });
  // @ts-expect-error A projection cannot accept a promised result either.
  latest(() => Promise.resolve(1));
  // @ts-expect-error The same restriction holds for keyed decoders.
  keyed(() => Promise.resolve(1));
  // @ts-expect-error Projection types do not supply a tuple at runtime.
  void latest(Number)["eventradio.v1.projection"];
  const rules = {
    trade: price,
    quote: keyed(latest(price)),
    level: keyed(price, (symbol: string, depth: number) => `${symbol}:${depth}`),
    optional: keyed(Number, (name: string = "USD") => name),
    paired,
    line: (raw: unknown): ReturnType<typeof JSON.parse> => JSON.parse(String(raw)),
  } satisfies Events;
  const wire = testSource(rules);
  const live = createClient({ market: wire.source, news: source(adapter, { note: String }) });
  const { trade, quote, optional, level } = live.events.market;
  const q: Channel<{ last: number }> = quote("NOVA");
  q.on((tick) => tick.last.toFixed(), { onError: (problem) => console.warn(problem.cause) });
  live.events.market.paired.on((n) => n.toFixed());
  live.events.market.paired.value.getSnapshot()?.total.toFixed();
  optional();
  optional("EUR");
  level("NOVA", 2);
  wire.emit("optional", [], 1);
  const keys: readonly [string, number] = ["NOVA", 1];
  wire.emit("level", keys, { last: 2 });
  wire.raw("level", ["NOVA", 1], "3");
  wire.emit("level", ["NOVA", 1], { last: 2 });
  const bus = local({ trade: latest(price), line: String });
  bus.emit("trade", { last: 1 });
  bus.raw("trade", "2");
  const make = <const E extends Events>(events: Checked<E>): Source<E> => source(adapter, events);
  make({ tick: Number });
  // @ts-expect-error This source does not exist.
  void live.events.other;
  // @ts-expect-error A source only has its own events.
  void live.events.news.trade;
  // @ts-expect-error A handler receives a price, not a string.
  trade.on((v: string) => v);
  // @ts-expect-error No such field on the event.
  trade.on((tick) => void tick.amount);
  trade.on(
    () => {},
    // @ts-expect-error A handler option is an object.
    () => {},
  );
  // @ts-expect-error A decoder alone makes no key function.
  trade("NOVA");
  // @ts-expect-error A key is required.
  quote();
  // @ts-expect-error The default key is a string.
  quote(1);
  // @ts-expect-error A numeric depth is required.
  level("NOVA", "2");
  // @ts-expect-error A state is not a change.
  live.events.market.paired.on((n) => void n.total);
  // @ts-expect-error A change is not the projected state.
  void live.events.market.paired.value.getSnapshot()?.toFixed;
  // @ts-expect-error JSON.parse supplies no type evidence.
  live.events.market.line.on((parsed) => void parsed.missing);
  // @ts-expect-error A decoder checks unknown input.
  source(adapter, { bad: (n: number) => n });
  // @ts-expect-error Void is not an event.
  source(adapter, { empty: () => {} });
  // @ts-expect-error Promised undefined is not an event.
  testSource({ empty: () => Promise.resolve(undefined) });
  // @ts-expect-error Undefined marks an absent value.
  latest(() => undefined);
  // @ts-expect-error A keyed event must also have a value.
  keyed(() => {});
  // @ts-expect-error Declare the argument type rather than inferring never.
  testSource({ bad: keyed(Number, (key) => key) });
  // @ts-expect-error Local inputs do not take key arguments.
  local({ quote: keyed(price) });
  // @ts-expect-error Keep each payload correlated with its name.
  bus.emit("line", { last: 1 });
  // @ts-expect-error Unknown local event.
  bus.raw("other", {});
  // @ts-expect-error Wrong driver event.
  wire.emit("other", 3);
  // @ts-expect-error Both components are required.
  wire.emit("level", ["NOVA"], { last: 4 });
  // @ts-expect-error The key tuple is missing.
  wire.raw("quote", "42");
  // @ts-expect-error Wrong payload field type.
  wire.emit("trade", { last: "2" });
  // @ts-expect-error The driver charges inputs itself.
  wire.emit("trade", { last: 2 }, 32);
}

// @ts-expect-error An object with no projection witness is not an event rule.
local({ count: {} });
// @ts-expect-error A symbol alone does not supply the projection type pair.
local({ count: { [Symbol.iterator]: Number } });

// Keep the 0.1.0 consumer's narrowing even when a source accepts another copy's projection.
export function projectionOrNone(rule: Rule): Projection<unknown, unknown> | undefined {
  return typeof rule === "function" ? undefined : rule;
}

// @ts-expect-error Only an input with a projection witness can cross the package boundary.
const missing: Rule = {};
void missing;

testSource({ count: Number }, { policy: { retryOnReturn: true } });
// @ts-expect-error The network return policy takes a boolean.
testSource({ count: Number }, { policy: { retryOnReturn: 1 } });

const beat: NonNullable<Protocol<string>["heartbeat"]> = {
  everyMs: 100,
  immediate: true,
  frame: () => "ping",
};
// @ts-expect-error The first send is selected with a boolean.
const badBeat: typeof beat = { ...beat, immediate: 1 };
void badBeat;
