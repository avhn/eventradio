# Recipes

Each block is a complete file from the repository. The tests use the same files with a simulated server or clock. Replace the example addresses and the meaning of each server reply with your own. The [API reference](api.md) lists the options.

## Your own protocol

Start with `webSocket(url, events)` if your server sends JSON like `{"event":"quote","key":"NOVA","data":12}` without being asked. If you can change the server and want subscriptions, use [channels](api.md#channels). Otherwise describe its messages with a [protocol](api.md#protocol). Here is how to fit one to the prices server below.

1. Write down one incoming frame. This server sends `{"NOVA":13,"LIME":8}`. Parse the text once in `read`. Return one packet per symbol, with `event: "quote"`, the symbol as `key` and the price as `data`. Return `undefined` for a frame you can ignore. Throw if the frame is invalid.
2. Choose the rule for one payload. `price` checks a finite number. A quote replaces the previous price for that symbol, so use `keyed(latest(price))`. For a partial change, leave off `latest` and merge it in your app.
3. Describe opening the connection. `hello` requests the whole list. `waitForReady` holds early events. Check the first list before returning the snapshot packet followed by `ready`. A broken list must never let the joins start.
4. Make `join` return the room name. This server accepts a join without replying. If yours answers, set `confirms: true` and return `joined` or `denied` from `read` with the join id. Have the server send the answer before the data.
5. Supply `leave` if the server can unsubscribe. If it cannot, leave it out. Releasing a joined room then plans a reconnect for this source. A server that sends everything needs neither `join` nor `leave`.
6. Add a heartbeat only if the server expects one. Here any incoming message answers `ping`. For a server that requires a specific reply, set `heartbeat.confirms` and return a `pong` packet for that reply.

## Prices in rooms

This server sends a snapshot before it accepts room names. Later frames may change several symbols at once. The list is `live.events.prices.snapshot` and the changes to one price are `live.events.prices.quote("NOVA")`. They are separate channels, and changes are never written into the list.

Listen to `snapshot` before the first room, because the server sends the list only once per connection. Then `priceOf` picks what to show. Do not write `quote ?? snapshot[symbol]`: after a reconnect the last quote is older than the new list.

A fast switch from room A to B to C can share one [planned reconnect](architecture.md#planned-reconnects).

[examples/recipes/prices.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/prices.ts)

```ts
import { keyed, latest, type Channel } from "eventradio";
import { webSocket, type Frame, type Protocol, type SocketOptions } from "eventradio/websocket";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new Error("prices.quote: Send a finite price.");
  return raw;
}

function table(raw: unknown): raw is Record<string, unknown> {
  return !!raw && typeof raw === "object" && !Array.isArray(raw);
}

// Check the whole snapshot before allowing joins, even when nobody watches the snapshot itself.
class Snapshot {
  readonly prices: Record<string, number>;

  constructor(raw: unknown) {
    if (!table(raw)) throw new Error("prices.snapshot: Send a price for each symbol.");
    this.prices = Object.fromEntries(
      Object.entries(raw).map(([key, value]) => [key, price(value)]),
    );
  }
}

function snapshot(raw: unknown) {
  if (!(raw instanceof Snapshot)) throw new Error("prices.snapshot: Check the initial price list.");
  return raw.prices;
}

function read(frame: Frame) {
  if (typeof frame !== "string") throw new Error("prices.quote: Send JSON text.");
  const row: unknown = JSON.parse(frame);
  if (!table(row)) throw new Error("prices.quote: Send prices by symbol.");
  return row;
}

// First {"snapshot":{"NOVA":12}}, then changes such as {"NOVA":13,"LIME":8}.
const rooms: Protocol = {
  hello: () => ["snapshot"],
  waitForReady: true,
  join: ({ key }) => key,
  heartbeat: { everyMs: 10000, frame: () => "ping" },
  read(frame) {
    if (frame === "pong") return { type: "pong" };
    const row = read(frame);
    if ("snapshot" in row)
      return [{ event: "snapshot", data: new Snapshot(row.snapshot) }, { type: "ready" }];
    return Object.entries(row).map(([key, data]) => ({ event: "quote", key, data }));
  },
};

/** Read the first prices before joining rooms. This server has no way to leave one.
 * @example
 * const live = createClient({ prices: prices() });
 * live.events.prices.snapshot.on(console.log);
 * live.events.prices.quote("NOVA").on(console.log);
 */
export function prices(options: SocketOptions = {}) {
  return webSocket(
    "wss://prices.example/rooms",
    {
      snapshot: latest(snapshot),
      quote: keyed(latest(price)),
    },
    { ...options, protocol: rooms },
  );
}

/** Prefer a change from this connection, then its first list. Return undefined while neither is current.
 * @example
 * const { quote, snapshot } = createClient({ prices: prices() }).events.prices;
 * const show = () => console.log(priceOf("NOVA", quote("NOVA"), snapshot));
 */
export function priceOf(
  symbol: string,
  quote: Channel<number>,
  snapshot: Channel<Record<string, number>>,
) {
  if (quote.status.getSnapshot().freshness === "current") return quote.value.getSnapshot();
  if (snapshot.status.getSnapshot().freshness === "current")
    return snapshot.value.getSnapshot()?.[symbol];
}
```

## A token that expires

This chat server expects a login frame, then sends `session.ready`. A line can arrive before that answer. It waits and reaches the listener only if the attempt succeeds. Read the token again on every attempt. Refresh it when `refresh` is true and stop the lookup if `signal` is aborted. The names `TOKEN_EXPIRED` and `SESSION_REVOKED` are reserved by this server. Use the `close` option instead if your server signals refusal with a close code.

[examples/recipes/chat.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/chat.ts)

```ts
import { webSocket, type Protocol, type SocketOptions } from "eventradio/websocket";

function message(raw: unknown) {
  if (typeof raw !== "string") throw new Error("chat.message: Send a line of text.");
  return raw;
}

const session: Protocol = {
  waitForReady: true,
  read(frame) {
    if (frame === "session.ready") return { type: "ready" };
    if (frame === "TOKEN_EXPIRED") return { type: "fail", how: "refresh" };
    if (frame === "SESSION_REVOKED") return { type: "fail", how: "refused" };
    return { event: "message", data: frame };
  },
};

/** Get a token for each connection. Return null once the user has to sign in again.
 * @example
 * const live = createClient({ chat: chat(async () => "example") });
 * live.events.chat.message.on(console.log);
 */
export function chat(
  token: (signal: AbortSignal, refresh: boolean) => Promise<string | null>,
  options: SocketOptions = {},
) {
  return webSocket(
    async ({ signal, refresh }) => {
      const login = await token(signal, refresh);
      if (login === null) return "refused";
      return { url: "wss://chat.example/session", login: JSON.stringify({ login }) };
    },
    { message },
    { ...options, protocol: session },
  );
}
```

Changing a token in storage does not disturb a working socket. `refresh` asks for a new token on the next attempt. `now` suits an app that already has a replacement. Repeated failures [back off](architecture.md#retries-and-minimum-waits). If the login is gone for good, the function you pass to `webSocket` returns `"refused"`. Here it does so when your token reader returns `null`. Throwing an error there leads to another attempt.

## Switching users

Use this with the chat server above. Give each login its own token reader. Pass the old client to `switchUser` before displaying the next account. Save it next to `chat.ts`. If Node.js runs the TypeScript files directly, change the import of `./chat.js` to `./chat.ts`. A late token for the previous account cannot open another socket. On logout without a new account call `live.end()` and remove the old screen. Clear any copies of messages in your app too.

[examples/recipes/session.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/session.ts)

```ts
import { createClient, type Options, type Session } from "eventradio";
import type { SocketOptions } from "eventradio/websocket";
import { chat } from "./chat.js";

/** Retire the previous login before making the next one available to the screen.
 * @example
 * const first = switchUser(undefined, async () => "first");
 * const second = switchUser(first, async () => "second");
 * second.end();
 */
export function switchUser(
  previous: Session | undefined,
  token: (signal: AbortSignal, refresh: boolean) => Promise<string | null>,
  options: Options & Pick<SocketOptions, "make"> = {},
) {
  previous?.end();
  return createClient({ chat: chat(token, options) }, options);
}
```

## Refetch after a change

Some servers know which keys changed and leave the values to an HTTP endpoint. This one sends a JSON list such as `["stars","reads"]` after a request for a snapshot. It sends shorter lists after that. Call `counters` with your refetch function and end the returned client on logout. The next connection asks for the list again, so a missed change can be picked up by the new fetch.

[examples/recipes/counters.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/counters.ts)

```ts
import { createClient, type Options } from "eventradio";
import { webSocket, type Protocol, type SocketOptions } from "eventradio/websocket";

function name(raw: unknown) {
  if (typeof raw !== "string" || !raw) throw new Error("counters.changed: Send a counter name.");
  return raw;
}

// The first list names all counters. Later lists name only those that changed.
const updates: Protocol = {
  hello: () => ["snapshot"],
  read(frame) {
    if (typeof frame !== "string") throw new Error("counters.changed: Send JSON text.");
    const keys: unknown = JSON.parse(frame);
    if (!Array.isArray(keys)) throw new Error("counters.changed: Send a list of names.");
    return keys.map((data: unknown) => ({ event: "changed", data }));
  },
};

/** Ask for a fresh list on each connection and refetch every key in it.
 * @example
 * const live = counters(key => console.log("Refresh", key));
 * live.end();
 */
export function counters(
  refetch: (key: string) => void,
  options: Options & Pick<SocketOptions, "make"> = {},
) {
  const counters = webSocket(
    "wss://counts.example/live",
    { changed: name },
    { ...options, protocol: updates },
  );
  const live = createClient({ counters }, options);
  live.events.counters.changed.on(refetch);
  return live;
}
```

## Server-sent events

Use this when a server accepts a bearer token on a GET and responds with `Content-Type: text/event-stream`. Pass `fetch` and your token reader to `alerts`. An `event: alert` line followed by `data: Rain` and a blank line delivers `"Rain"` to `alert`. Leave off `event:` to deliver to `message`. Both share the request. This server uses short ASCII ids, a renewable 401 and a permanent 403.

[examples/recipes/alerts.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/alerts.ts)

```ts
import { sse, type StreamFetch } from "eventradio/sse";

/** Read named alerts over one authenticated stream.
 * @example
 * const feed = alerts(fetch, async () => "example");
 */
export function alerts(
  fetch: StreamFetch,
  token: (signal: AbortSignal, refresh: boolean) => Promise<string>,
) {
  return sse(
    async ({ signal, refresh }) => ({
      url: "https://inbox.example/alerts",
      headers: { Authorization: `Bearer ${await token(signal, refresh)}` },
    }),
    { alert: String, message: String },
    {
      fetch,
      asciiIds: true,
      classify: (status) => (status === 401 ? "refresh" : status === 403 ? "refused" : "retry"),
    },
  );
}
```

The client sets `Accept` and `Last-Event-ID` itself. An empty id clears the previous one. A server can use the id to resume the feed, but the app still needs a way to fetch fresh data after a break. For JSON in `data:`, parse the text in your decoder and check the result before returning it.

## React Native

For an Expo app, use `import { fetch } from "expo/fetch"` in the app and pass that function as the first argument of `alerts(fetch, token)` above. [Expo's streaming example](https://docs.expo.dev/versions/latest/sdk/expo/) shows how it reads bytes before the response ends. eventradio uses the same reader. It requires an explicit [streaming fetch](api.md#streamfetch) on React Native. The recipe sets `asciiIds: true` so a non-ASCII id is reported and cleared before the next request.

Use `live.pause()` when the app should disconnect in the background and `live.resume()` on return. Do not use `end()` for a temporary pause. The tests pass a stream in place of the mobile network. Check that your device receives the first event while the server keeps the response open.

## Sharing a client in React

This WebSocket sends a full unread count in `{"event":"unread","data":3}`. Call `createInbox` once when starting the app or signing in. Pass that client as `live` to `Inbox`. The header and menu both watch the count. Removing one badge keeps the subscription for the other. For server rendering, keep any private client local to its request.

[examples/recipes/inbox.tsx](https://github.com/avhn/eventradio/blob/main/examples/recipes/inbox.tsx)

```tsx
"use client";
import { createClient, latest, type Channel } from "eventradio";
import { useStatus, useValue } from "eventradio/react";
import { webSocket } from "eventradio/websocket";

function count(raw: unknown) {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
    throw new Error("mail.unread: Send a nonnegative integer.");
  return raw;
}

/** Use the same decoder on the server's messages and in tests.
 * @example
 * const mail = webSocket("wss://inbox.example/live", inboxEvents);
 */
export const inboxEvents = { unread: latest(count) };

/** Make one client when the app starts. Pass it to each screen that needs it.
 * @example
 * const live = createInbox("wss://inbox.example/live");
 */
export function createInbox(url: string) {
  return createClient({ mail: webSocket(url, inboxEvents) });
}

function Badge({ unread }: { unread: Channel<number> }) {
  const value = useValue(unread);
  const { freshness } = useStatus(unread.status);
  return <span>{freshness === "current" ? `${value} unread` : freshness}</span>;
}

/** The header and the menu share a subscription.
 * @example
 * const view = <Inbox live={createInbox("wss://inbox.example/live")} />;
 */
export function Inbox({ live }: { live: ReturnType<typeof createInbox> }) {
  const { unread } = live.events.mail;
  return (
    <>
      <header>
        Inbox: <Badge unread={unread} />
      </header>
      <nav>
        Mail: <Badge unread={unread} />
      </nav>
    </>
  );
}
```

For a busy stream, [this component](https://github.com/avhn/eventradio/blob/main/examples/react.tsx) records each reading with `useEvent` while `useValue` updates the displayed temperature at most once per interval. A slowed value can be older than the newest one, so the component calls it the last reading and shows the state of the feed separately.

## Updating a query cache

Use this for a feed that sends complete values, like the count above. Pass your cache, the account name and `live.events.mail.unread` to `saveUnread`. Any object with the method shown here fits. The function returns a stop function. The cache only receives new events, so keep your initial query. If the server sends only a hint, [refetch the key](#refetch-after-a-change) instead.

[examples/recipes/cache.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/cache.ts)

```ts
import type { Channel } from "eventradio";

interface Cache {
  setQueryData(key: readonly ["unread", string], value: number): unknown;
}

/** Write complete counts under the key for this account. Return a way to stop.
 * @example
 * const follow = (cache: Cache, unread: Channel<number>) => saveUnread(cache, "lee", unread);
 */
export function saveUnread(cache: Cache, account: string, unread: Channel<number>) {
  return unread.on((count) => {
    if (unread.status.getSnapshot().freshness === "current")
      cache.setQueryData(["unread", account], count);
  });
}
```

Keep the account in the key. Remove private entries on logout. If a request is already in flight, prevent its older result from replacing a newer event. Ending the client cannot clear a separate cache.

## Testing a component

This test stands in for the same inbox server. It uses the real count decoder with `raw`. Dropping the connection has to hide both counts. Opening the next connection must leave them hidden until the server sends a new count, even if that count is zero. To run it in your project, install the test tools with `bun add -d happy-dom @testing-library/react @testing-library/dom`. Then run `bun test --environment=happy-dom`. Change the import of the inbox to your own path.

[tests/inbox.test.tsx](https://github.com/avhn/eventradio/blob/main/tests/inbox.test.tsx)

```tsx
import { expect, test } from "bun:test";
import { act, render } from "@testing-library/react";
import { createClient } from "eventradio";
import { fakeClock, testSource } from "eventradio/testing";
import { Inbox, inboxEvents } from "../examples/recipes/inbox.js";

test("both badges hide the old count until a new one arrives", () => {
  const clock = fakeClock([0]);
  const mail = testSource(inboxEvents);
  const errors: string[] = [];
  const live = createClient({ mail: mail.source }, { clock, onError: (p) => errors.push(p.code) });
  const view = render(<Inbox live={live} />);
  try {
    const first = mail.at(0);
    act(() => {
      first.open();
      mail.raw("unread", 3);
    });
    expect(first.joins).toHaveLength(1);
    expect(view.getAllByText("3 unread")).toHaveLength(2);
    act(first.down);
    expect(view.getAllByText("stale")).toHaveLength(2);
    act(() => {
      clock.advance(125);
      mail.at(1).open();
    });
    expect(view.getAllByText("stale")).toHaveLength(2);
    act(() => mail.raw("unread", 0));
    expect(view.getAllByText("0 unread")).toHaveLength(2);
    expect(errors).toEqual(["transport"]);
  } finally {
    view.unmount();
    live.end();
  }
  expect(clock.pending()).toBe(0);
});
```

The first random sample is zero, so the first retry takes 125 ms on the simulated clock. `advance` runs due tasks. To test a tab that slept through a deadline, move time with `jump` first and call `live.resume()` before running the timers.
