# Protocols

Use this page if you already run a server that speaks one of these protocols. eventradio is only the client here. To write your own server, read the [server guide](server.md).

Each source was tested against a running server: `graphql-ws`, Phoenix, Soketi and ASP.NET Core SignalR. Laravel Reverb and Supabase Realtime follow the same protocols, but were not tested against a running service.

Each source listens. It does not send your app's commands. It works with `createClient`, the [framework bindings](recipes.md#framework-bindings), [`fromWorker`](recipes.md#running-a-source-in-a-worker) and [`tabs`](recipes.md#sharing-a-connection-between-tabs). [In a worker or across tabs](#in-a-worker-or-across-tabs) shows where your functions run.

## Values after a break

A break marks a kept value `stale`. Reconnecting does not change that. A plain decoder gives the next event `unknown` freshness, not `current`. On the first join there is no value until the server sends one.

eventradio does not ask these servers to send missed messages again, and it does not promise that you get them. You can turn on a replay in your server or in a join payload, such as Supabase broadcast replay. Replayed messages arrive like any other message. eventradio does not check that they fill the gap.

If every message holds the whole value, wrap the decoder in `latest`. The next message then makes the channel `current`, also when it is a replayed one.

If a message only says that something changed, or holds only a part, load the value yourself. Load after each join and after each message. `ready` changes on a new connection and `losses` changes on a break.

```ts
import type { Channel } from "eventradio";

export function follow<T>(
  changes: Channel<unknown>,
  load: (signal: AbortSignal) => Promise<T>,
  show: (value: T) => void,
) {
  const { signal } = changes.scope;
  let seen = "";
  let breaks = 0;
  let wanted = false;
  let busy = false;
  async function reload() {
    wanted = true;
    if (busy) return;
    busy = true;
    while (wanted && !signal.aborted) {
      wanted = false;
      const before = breaks;
      try {
        const value = await load(signal);
        // The login or subscription may have ended during the request.
        if (!signal.aborted && before === breaks) show(value);
      } catch (cause) {
        if (!signal.aborted && before === breaks) console.error(cause);
      }
    }
    busy = false;
  }
  function check() {
    const { phase, ready, losses } = changes.status.getSnapshot();
    const join = phase === "active" ? `${ready}:${losses}` : "";
    if (join === seen) return;
    if (seen) {
      breaks++;
      wanted = false;
    }
    seen = join;
    if (join) void reload();
  }
  const unwatch = changes.status.subscribe(check);
  const stop = changes.on(() => void reload());
  check();
  return () => {
    breaks++;
    wanted = false;
    unwatch();
    stop();
  };
}
```

Pass the signal to `fetch` in `load`. Call the returned stop function when the screen closes. Ending the login aborts the signal. Even if the request finishes, its answer cannot reach the next login.

These protocols give no order between your load and live messages. The example therefore never applies a message to a loaded value. It loads again. This needs a server that saves a change before it announces it.

With TanStack Query, [`refetch`](recipes.md#refreshing-a-tanstack-query-key) can do the reload for you.

## GraphQL subscriptions

`eventradio/graphql` speaks `graphql-transport-ws`, the protocol of the `graphql-ws` library. One socket carries all subscriptions.

```ts
import { createClient } from "eventradio";
import { graphql, subscription } from "eventradio/graphql";

const feed = graphql("wss://example.org/graphql", {
  ticks: subscription("subscription { ticks }", { decode: (data) => data }),
});
const live = createClient({ feed });
live.events.feed.ticks.on(console.log);
```

The decoder receives the `data` of each result. Pass `print` from `graphql` to use a generated `TypedDocumentNode`.

**Login and private channels.** `connectionParams` provides the `connection_init` payload on each attempt. A subscription with `variables` takes a string key, so each room is its own channel. Your server decides who may subscribe.

```ts
import { graphql, subscription } from "eventradio/graphql";

declare function token(refresh: boolean): Promise<string>;

const unread = subscription("subscription ($room: ID!) { unread(room: $room) }", {
  variables: (room) => ({ room }),
  decode: (data) => data,
});
export const chat = graphql(
  "wss://example.org/graphql",
  { unread },
  {
    connectionParams: async ({ refresh }) => ({ token: await token(refresh) }),
    close: (code) => (code === 4403 ? "refresh" : undefined),
  },
);
```

**Refusal and expired login.** An `error` message refuses only its channel. A `complete` message ends the channel without a retry. A result with `errors` marks the channel stale and reports them to `onError`. The close codes that `graphql-ws` treats as fatal stop the source, and so does 4403. If your server closes with one of these for an expired token, return `"refresh"` from `close`, as above. `connectionParams` then receives `refresh: true`. Return `"refused"` from it if access cannot be renewed.

**Not supported.** Queries and mutations, GraphQL over server-sent events and the older `subscriptions-transport-ws` protocol.

## Phoenix channels and Supabase Realtime

`eventradio/phoenix` speaks Phoenix serializer version 2. The key of an event is its topic. Events on one topic share one join.

```ts
import { createClient, keyed } from "eventradio";
import { phoenix } from "eventradio/phoenix";

// The server pushes "line" with a string as its payload, such as "hello".
const chat = phoenix("wss://example.org/socket/websocket?vsn=2.0.0", { line: keyed(String) });
const live = createClient({ chat });
live.events.chat.line("room:lobby").on(console.log);
```

**Login and private channels.** Pass a function instead of the URL to read a token on every attempt. `params` returns the join payload of a topic. The client sends a heartbeat every 25 seconds. If your server closes quiet sockets sooner, set `heartbeatMs`.

**Supabase Realtime.** Topics that start with `realtime:` follow Supabase Realtime. Listen for `broadcast`, `postgres_changes` or `system`. This listener receives each row that is added to `public.notes`.

```ts
import { createClient, keyed } from "eventradio";
import { phoenix } from "eventradio/phoenix";

declare const projectUrl: string; // Such as https://abc.supabase.co
declare const publicKey: string; // The public key of the project.
declare function accessToken(refresh: boolean): Promise<string>; // The token of the user.

function note(payload: unknown) {
  // The payload is { ids, data: { type, schema, table, record, ... } }.
  const { data } = payload as { data?: { record?: { text?: unknown } } };
  if (typeof data?.record?.text !== "string")
    throw new TypeError("db.postgres_changes: Select a text column in public.notes.");
  return data.record.text;
}

let token = "";
const db = phoenix(
  async ({ refresh }) => {
    token = await accessToken(refresh);
    const socket = projectUrl.replace(/^http/, "ws");
    return { url: `${socket}/realtime/v1/websocket?apikey=${publicKey}&vsn=2.0.0` };
  },
  { postgres_changes: keyed(note) },
  {
    params: () => ({
      access_token: token,
      config: { postgres_changes: [{ event: "INSERT", schema: "public", table: "notes" }] },
    }),
  },
);
const live = createClient({ db });
live.events.db.postgres_changes("realtime:notes").on(console.log);
```

Put every filter you want in `config.postgres_changes`. Listen for `system` messages to see why the database refused one. For a private broadcast channel, set `private: true` in `config` and listen for `broadcast`.

**Refusal and expired login.** An unmatched topic or a denied permission refuses the whole topic and clears its values. Other join errors back off and retry. A crash of a channel retries only that topic. On Realtime, an expired token reconnects and calls the URL function with `refresh: true`. On your own Phoenix server, `joinError` decides what a rejected join means. Return `"refresh"` from it for an expired login.

**Not supported.** Pushing messages to the server, serializer version 1, long polling and updating the token of a joined channel. Presence arrives as `presence_state` and `presence_diff` messages. It is not merged into a list.

## Pusher, Laravel Reverb and Soketi

`eventradio/pusher` speaks Pusher protocol 7, which Laravel Reverb and Soketi serve too. The limits on this page apply to them as well, so try your channels and logins against your own server. Give the socket URL up to `/app/KEY`. The key of an event is the full channel name.

```ts
import { createClient, keyed } from "eventradio";
import { pusher } from "eventradio/pusher";

// The server sends "price" with a number as its data, such as 42.
const feed = pusher("wss://example.org/app/key", { price: keyed(Number) });
const live = createClient({ feed });
live.events.feed.price("stocks").on(console.log);
```

**Login and private channels.** `authorize` asks your server for the signature of each `private-` or `presence-` channel. It returns `{ auth }`. For a presence channel it also returns `channel_data`, the signed JSON string that holds the `user_id`. `signIn` signs in the user on each connection and returns `{ auth, user_data }`. With `signIn`, a presence channel needs no `channel_data`. Keep the app secret on your server.

```ts
import { keyed } from "eventradio";
import { pusher } from "eventradio/pusher";

declare function sign(request: {
  socket_id: string;
  channel_name: string;
  refresh: boolean;
  signal: AbortSignal;
}): Promise<{ auth: string; channel_data?: string } | "refused" | "refresh">;

export const orders = pusher(
  "wss://example.org/app/key",
  { "order.sent": keyed(Number) },
  {
    authorize: ({ socketId, channel, refresh, signal }) =>
      sign({ socket_id: socketId, channel_name: channel, refresh, signal }),
  },
);
```

For presence, listen for `pusher_internal:subscription_succeeded` to get the roster. Listen for `pusher_internal:member_added` and `pusher_internal:member_removed` for changes.

**Refusal and expired login.** For one channel, `authorize` returning `"refused"` stops only that channel. So does a subscription error with status 401, 403 or 4009. A thrown error retries the channel. Returning `"refresh"` reconnects the source. Without `signIn`, the next signature request then has `refresh: true`.

For the connection, `signIn` returning `"refused"` stops the whole source. A thrown error retries the connection. Returning `"refresh"` reconnects, and `signIn` then receives `refresh: true`. With `signIn`, `authorize` always receives `refresh: false`, so renew the login in `signIn`.

A close code from 4000 to 4099 stops the source, except that 4000 upgrades `ws` to `wss` once.

**Not supported.** Encrypted channels, sending client events, events sent to a signed-in user rather than to a channel and HTTP fallback transports. A presence channel gives you the raw roster and member events, not a maintained member list.

## ASP.NET Core SignalR

`eventradio/signalr` connects to a hub over WebSockets with the JSON protocol, version 1. It skips negotiation, so the hub must accept that. The event name is the hub's target name.

```ts
import { createClient, keyed } from "eventradio";
import { signalR } from "eventradio/signalr";

// The hub calls Clients.All.SendAsync("Quote", "NOVA", 42).
const prices = signalR("https://example.org/prices", { Quote: keyed(Number) });
const live = createClient({ prices });
live.events.prices.Quote("NOVA").on(console.log);
```

The event name matches the target exactly. For a keyed event the first argument is the key and must be a string. One remaining argument goes to the decoder as it is, so the decoder above receives `42`. Several arguments, or none, arrive as a list.

**Login and private channels.** `accessToken` is read on every attempt and sent as the `access_token` query parameter. Use `wss` or `https` and keep query strings out of logs. `join` calls a hub method for a channel, or starts a server stream with `stream: true`. With `join` but no `leave`, leaving a group reconnects.

Values that the hub sends to the group before the join completes are kept and delivered after it, in order. So a hub method can send the current value and then return. If a listener comes back right after the last one left, the new join waits until the hub has completed the leave. A leave that fails reconnects.

```ts
import { keyed } from "eventradio";
import { signalR } from "eventradio/signalr";

// Returns a token that is valid now. Renew it first if it is about to expire.
declare function validToken(): Promise<string | null>;

export const prices = signalR(
  "https://example.org/prices",
  { Quote: keyed(Number) },
  {
    accessToken: () => validToken(),
    join: ({ key }) => ({ target: "Join", arguments: [key] }),
    leave: ({ key }) => ({ target: "Leave", arguments: [key] }),
  },
);
```

**Refusal and expired login.** A join that completes with an error refuses only that channel. `accessToken` returning `null` refuses the connection. A close message from the hub stops the source unless it sets `allowReconnect`. A rejected upgrade looks like a lost connection, so it is retried with a new call to `accessToken`. Do not wait for `refresh: true` to replace an expired token. It is set only when your `close` function returns `"refresh"` for a WebSocket close code that your server uses for this.

**Not supported.** Negotiation, Azure SignalR redirects, the server-sent events and long polling transports, MessagePack, stateful reconnect, streams from the client to the hub, results that the hub asks the client for and hub calls other than joining, leaving and server streams.

## Checking Socket.IO callbacks

For a server that calls back in reply to a heartbeat, set `protocol.heartbeat.confirms: true` and use [`acks.heartbeat`](recipes.md#checking-a-heartbeat-reply). Only a timely reply that the check accepts confirms the beat. Use `heartbeat.immediate` to send the first ping after readiness and the initial join requests, without waiting for their replies.

For rooms, use [`acks.room`](recipes.md#confirming-a-room-with-a-callback) with a direct owned socket. It holds input after the join request until the callback confirms the join. A failed join sets `Health.joinFailure` for that room, not for the whole connection. A borrowed socket leaves membership to its owner. Worker and tab relays do not carry the checked room's join and cleanup flow. They can still host a checked heartbeat, which is handled where the socket runs.

## In a worker or across tabs

With [`fromWorker`](recipes.md#running-a-source-in-a-worker), the source and its functions run in the worker. The page holds the listeners. It passes the event rules under the same name that `serveWorker` uses. The token function of the page runs in the page each time the worker calls `token()`.

```ts
import { createClient, keyed, latest } from "eventradio";
import { fromWorker } from "eventradio/worker";

declare function pageToken(refresh: boolean): Promise<string>;

function price(raw: unknown) {
  if (typeof raw !== "number") throw new TypeError("prices.Quote: Send a number.");
  return raw;
}

const prices = fromWorker(
  () => new Worker(new URL("./prices-worker.js", import.meta.url), { type: "module" }),
  { Quote: keyed(latest(price)) },
  { token: ({ refresh }) => pageToken(refresh) },
);
const live = createClient({ prices });
live.events.prices.Quote("NOVA").on(console.log);
```

This is `prices-worker.ts`:

```ts
import { keyed, latest } from "eventradio";
import { signalR } from "eventradio/signalr";
import { serveWorker } from "eventradio/worker";

function price(raw: unknown) {
  if (typeof raw !== "number") throw new TypeError("prices.Quote: Send a number.");
  return raw;
}

serveWorker({
  prices: (token) =>
    signalR(
      "https://example.org/prices",
      { Quote: keyed(latest(price)) },
      { accessToken: () => token() },
    ),
});
```

The connection stops with `unsupported` if the two names differ, if the worker asks for a token and the page gives no `token` function, or if you return the same worker twice. Messages travel from the worker to the page as copies, so they must support structured cloning.

With [`tabs`](recipes.md#sharing-a-connection-between-tabs), one tab owns the connection and runs the functions of the source. Every tab checks the raw messages with its own decoders, also when you chose decoding in a worker. The messages must support structured cloning. A browser without Web Locks or BroadcastChannel opens one connection per tab. Put the source and the account in the tab name.
