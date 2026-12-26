import type { TypedDocumentNode } from "@graphql-typed-document-node/core";
import { createClient, latest, type Channel } from "eventradio";
import { graphql, subscription } from "eventradio/graphql";
import { print } from "graphql";

export function checkGraphQL(
  room: TypedDocumentNode<{ count: number }, { room: string }>,
  total: TypedDocumentNode<{ total: number }, Record<string, never>>,
  search: TypedDocumentNode<{ names: string[] }, { prefix?: string }>,
) {
  const url = "wss://example.org/graphql";
  const roomEvent = subscription(room, { print, variables: (room) => ({ room }) });
  const totalEvent = subscription(total, { print });
  const options: { print: typeof print; decode?: (raw: unknown) => number } = { print };
  // @ts-expect-error An optional decoder cannot promise a number instead of the document data.
  subscription(total, options);
  // @ts-expect-error A keyed subscription needs the same guarantee.
  subscription(room, { ...options, variables: (room: string) => ({ room }) });
  const feed = graphql(url, {
    count: roomEvent,
    all: totalEvent,
    transformed: subscription(total, { print, decode: Number }),
    keyed: subscription(room, { print, variables: (room) => ({ room }), decode: latest(String) }),
    names: subscription(search, { print }),
    matching: subscription(search, { print, variables: (prefix) => ({ prefix }) }),
    raw: subscription("subscription { data }", { decode: (raw) => raw }),
    number: subscription("subscription { n }", { decode: latest(Number) }),
  });
  const live = createClient({ feed });
  const hall: Channel<{ count: number }> = live.events.feed.count("hall");
  const all: Channel<{ total: number }> = live.events.feed.all;
  hall.on((v) => v.count.toFixed());
  all.on((v) => v.total.toFixed());
  live.events.feed.transformed.on((n) => n.toFixed());
  live.events.feed.keyed("hall").on((s) => s.toUpperCase());
  live.events.feed.names.on((v) => v.names.join(","));
  live.events.feed.matching("A").on((v) => v.names.join(","));
  live.events.feed.number.on((n) => n.toFixed());
  const wrong = { print, variables: () => ({ prefix: 42 }) };
  // @ts-expect-error A stored variables function cannot silently select the unkeyed overload.
  subscription(search, wrong);
  // @ts-expect-error This field does not appear in the typed result.
  live.events.feed.count("hall").on((v) => void v.total);
  // @ts-expect-error A key must be a string.
  live.events.feed.count(1);
  // @ts-expect-error The total subscription has no key.
  live.events.feed.all("hall");
  // @ts-expect-error Unknown event names are not in the catalog.
  void live.events.feed.other;
  // @ts-expect-error Raw data remains unknown until it is checked.
  live.events.feed.raw.on((v) => void v.id);
  // @ts-expect-error The document needs a variables function.
  subscription(room, { print });
  // @ts-expect-error A generated variable cannot be given the wrong type.
  subscription(room, { print, variables: () => ({ room: 1 }) });
  // @ts-expect-error The document has to be printed before it goes on the wire.
  subscription(room, { variables: (room: string) => ({ room }) });
  const variables = (room: string) => ({ room });
  // @ts-expect-error A variables function cannot introduce an asynchronous decoder.
  subscription(room, { print, variables, decode: () => Promise.resolve(1) });
  // @ts-expect-error Direct operation definitions must also produce a value.
  graphql(url, { empty: { query: "subscription { count }", rule: () => undefined } });
  const invalid = { query: roomEvent.query, rule: Number, variables: (id: string) => ({ id }) };
  // @ts-expect-error An unkeyed rule has no key to pass to a variables function.
  graphql(url, { room: invalid });
  // @ts-expect-error The decoder must finish synchronously.
  subscription("subscription { count }", { decode: () => Promise.resolve(1) });
  // @ts-expect-error Undefined is reserved for the empty channel.
  subscription("subscription { count }", { decode: () => undefined });
}
