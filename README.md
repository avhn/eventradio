<h1 align="center"><picture><source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/avhn/eventradio/main/.github/assets/name-dark.svg"><img src="https://raw.githubusercontent.com/avhn/eventradio/main/.github/assets/name.svg" width="320" alt="eventradio"></picture></h1>

<p align="center">
  Typed live events in web and mobile apps, and the server that sends them.
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/eventradio"><img alt="npm" src="https://img.shields.io/npm/v/eventradio?color=0a7f7d"></a>
  <a href="https://github.com/avhn/eventradio/actions/workflows/ci.yml"><img alt="CI" src="https://img.shields.io/github/actions/workflow/status/avhn/eventradio/ci.yml?branch=main&label=ci&color=0a7f7d"></a>
  <a href="https://github.com/avhn/eventradio/blob/main/LICENSE"><img alt="License" src="https://img.shields.io/github/license/avhn/eventradio?color=0a7f7d"></a>
  <a href="#size"><img alt="Core: 8.2 kB gzip" src="https://img.shields.io/badge/core-8.2%20kB%20gzip-0a7f7d"></a>
  <a href="#size"><img alt="Runtime dependencies: 0" src="https://img.shields.io/badge/dependencies-0-0a7f7d"></a>
</p>

Use `live.events.mail.unread.on(showCount)` whether the count comes from a WebSocket, Socket.IO, server-sent events or polling. The inbox and its badge share one subscription. Both can see when the count goes stale.

Other sources keep running when mail drops. It also [works with GraphQL, Phoenix, Pusher and SignalR servers](docs/protocols.md). On the server, [the hub and the event stream](docs/server.md) publish to the same event map. [Try the demo](https://avhn.github.io/eventradio/), [find your import](#size), [read an example app](#example-apps) or [move an app that already has a socket](docs/moving.md).

## Install

Run `npm install eventradio` or `bun add eventradio`. The package ships ES modules and TypeScript types with no runtime dependencies. The [bindings](docs/recipes.md#framework-bindings) for React, Vue, Svelte, Solid and Angular are optional. Installing eventradio does not install a framework. See [compatibility](docs/compatibility.md) for tested versions and what can change in an upgrade.

## Quick start

Save this as `server.ts` and run `bun server.ts`. Each new connection gets the full unread count.

```ts
const server = Bun.serve({
  hostname: "127.0.0.1",
  port: 3000,
  fetch(request, server) {
    if (!server.upgrade(request)) return new Response(null, { status: 400 });
  },
  websocket: {
    open(socket) {
      socket.send('{"event":"unread","data":3}');
    },
    message() {},
  },
});
```

Save this as `live.ts` and run `bun live.ts` in another terminal. `mail` is the name you give the source. `unread` is the event name the server sends.

```ts
import { createClient, latest } from "eventradio";
import { webSocket } from "eventradio/websocket";

function count(raw: unknown) {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
    throw new Error("Expected an unread count.");
  return raw;
}

const mail = webSocket("ws://127.0.0.1:3000", { unread: latest(count) });
const live = createClient({ mail });
const unread = live.events.mail.unread;
const stop = unread.on((n) => console.log(n, "unread"));
```

The client prints `3 unread`. Restart the server. The listener prints `3 unread` again without a second call to `on`. Call `stop()` to remove it.

A quiet connection stays open by default. If your server sends at least every 10 seconds, pass `{ silenceMs: 30000 }` as the third argument to `webSocket` to reconnect after 30 seconds of silence. If quiet periods are normal, use a [ping](docs/recipes.md#a-hub-on-bun) that your server answers. That recipe also reads a plain text `pong`.

In a React app, keep the client outside the component. Leave off the last line and render `<Badge unread={unread} />`. The badge hides the old count when the client detects a break.

```tsx
import type { Channel } from "eventradio";
import { useStatus, useValue } from "eventradio/react";

export function Badge({ unread }: { unread: Channel<number> }) {
  const n = useValue(unread);
  const { freshness } = useStatus(unread.status);
  return <span>{freshness === "current" ? `${n} unread` : freshness}</span>;
}
```

[Vue, Svelte, Solid and Angular](docs/recipes.md#framework-bindings) have the same three readers under names that fit each framework.

## Size

Choose the imports you need. Sizes are minified and gzipped with framework peers excluded. Shared code can appear in several rows. The CLI targets Node.js. The server imports run on your server. The others run in the app.

| Import                        |        Size | Use it to                                                                                                                                    |
| ----------------------------- | ----------: | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `eventradio`                  |  8175 bytes | [Create a client](docs/api.md#createclient) and describe the events.                                                                         |
| `eventradio/websocket`        |  2964 bytes | [Listen on a WebSocket](#quick-start) with `webSocket(url, events)`.                                                                         |
| `eventradio/socket-io`        |  2701 bytes | [Borrow a socket](docs/moving.md) with `socketIO(socket, events)` or pass a factory.                                                         |
| `eventradio/sse`              |  3115 bytes | [Read an HTTP stream](docs/recipes.md#server-sent-events) with `sse(url, events)`.                                                           |
| `eventradio/poll`             |  1995 bytes | [Choose the next delay](docs/recipes.md#from-polling-to-server-sent-events) with `poll(request, events)`.                                    |
| `eventradio/graphql`          |  3977 bytes | [Listen to GraphQL subscriptions](docs/protocols.md#graphql-subscriptions) with `graphql(url, subscriptions)`.                               |
| `eventradio/phoenix`          |  4491 bytes | [Join Phoenix or Supabase channels](docs/protocols.md#phoenix-channels-and-supabase-realtime) with `phoenix(url, events)`.                   |
| `eventradio/pusher`           |  3853 bytes | [Listen over Pusher protocol 7](docs/protocols.md#pusher-laravel-reverb-and-soketi) with `pusher(url, events)`.                              |
| `eventradio/signalr`          |  4552 bytes | [Listen to a SignalR hub](docs/protocols.md#aspnet-core-signalr) with `signalR(url, events)`.                                                |
| `eventradio/local`            |   429 bytes | [Send local events](#local-events) with `local(events)`.                                                                                     |
| `eventradio/store`            |  1086 bytes | [Read a snapshot](docs/recipes.md#borrowing-a-store) with `fromStore(store)`.                                                                |
| `eventradio/server`           |  4085 bytes | [Serve your WebSocket](#send-from-your-server) with `createHub(options)`.                                                                    |
| `eventradio/server/sse`       |  3369 bytes | [Serve server-sent events](docs/server.md#event-streams) with `createStream(options)`.                                                       |
| `eventradio/ordered`          |  4294 bytes | [Recover missing changes](docs/ordered.md) with `ordered(options)`.                                                                          |
| `eventradio/schema`           |   743 bytes | [Use a schema as a decoder](docs/recipes.md#validating-with-a-schema) with `schema(Price)`.                                                  |
| `eventradio/worker`           |  7144 bytes | [Move the connection off the page](docs/recipes.md#running-a-source-in-a-worker) with `fromWorker(open, events)` and `serveWorker(sources)`. |
| `eventradio/tabs`             | 16802 bytes | [Share a connection across tabs](docs/recipes.md#sharing-a-connection-between-tabs) with `tabs(source, { name })`.                           |
| `eventradio/react`            |  1451 bytes | [Show a value](docs/recipes.md#sharing-a-client-in-react) with `useValue(channel)`.                                                          |
| `eventradio/vue`              |  1797 bytes | [Read a Vue ref](docs/recipes.md#sharing-a-client-in-vue) with `useValue(() => props.unread)`.                                               |
| `eventradio/svelte`           |  2730 bytes | [Read a Svelte store](docs/recipes.md#sharing-a-client-in-svelte) with `useValue(channel)`.                                                  |
| `eventradio/solid`            |  1742 bytes | [Read a Solid accessor](docs/recipes.md#sharing-a-client-in-solid) with `createValue(() => props.unread)`.                                   |
| `eventradio/angular`          |  1801 bytes | [Read an Angular signal](docs/recipes.md#sharing-a-client-in-angular) with `injectValue(channel)`.                                           |
| `eventradio/resume`           |   908 bytes | [Follow a page or app](docs/recipes.md#returning-to-the-app) with `page` or `native(AppState)`.                                              |
| `eventradio/push`             |   978 bytes | [Listen for hints](docs/recipes.md#push-hints) with `push(listen, { audience })`.                                                            |
| `eventradio/push/worker`      |   462 bytes | [Forward a hint](docs/recipes.md#in-the-service-worker) with `handlePush` and `forwardPush`.                                                 |
| `eventradio/query`            |  2349 bytes | [Refresh TanStack Query 5 keys](docs/recipes.md#refreshing-a-tanstack-query-key) with `refetch(channel, cache, key)`.                        |
| `eventradio/trace`            |   933 bytes | [Keep a history of decisions](docs/debugging.md) with `createRecorder()`.                                                                    |
| `eventradio/devtools`         |  5335 bytes | [Inspect a timeline](docs/debugging.md#open-the-panel) with `mountPanel(host, recorder)` or `panelPlugin(recorder)`.                         |
| `eventradio/mcp`              |  4747 bytes | [Serve a report](docs/debugging.md#share-a-report-over-mcp) with `serveTrace(read)`.                                                         |
| `eventradio/testing`          |  4120 bytes | [Test a reconnect](#testing-without-a-network) or [repeat a failure](docs/recipes.md#repeating-a-failure).                                   |
| `eventradio/testing/contract` |  9775 bytes | [Test your adapter](docs/api.md#checkadapter) with `checkAdapter(make)`.                                                                     |
| CLI                           | 19621 bytes | [Inspect a stream](docs/debugging.md#listen-in-a-terminal) with `npx eventradio listen URL`.                                                 |
| `createClient` + `webSocket`  | 10103 bytes | Build a basic WebSocket client.                                                                                                              |

CI checks these sizes and that unused imports add nothing to the core. See the [API reference](docs/api.md), [protocols](docs/protocols.md), [recipes](docs/recipes.md) and [delivery benchmarks](docs/benchmarks.md).

## Use the server you have

Each of these sources goes into `createClient` like `webSocket` does. [Protocols](docs/protocols.md) shows login, private channels and what is not supported.

```ts
import { keyed } from "eventradio";
import { graphql, subscription } from "eventradio/graphql";
import { phoenix } from "eventradio/phoenix";
import { pusher } from "eventradio/pusher";
import { signalR } from "eventradio/signalr";

// The decoder receives the result data, such as { ticks: 42 }.
const ticks = subscription("subscription { ticks }", { decode: (data) => data });
graphql("wss://example.org/graphql", { ticks });
// These servers send a string for line and a number for price and Quote.
phoenix("wss://example.org/socket/websocket?vsn=2.0.0", { line: keyed(String) });
pusher("wss://example.org/app/key", { price: keyed(Number) });
signalR("https://example.org/prices", { Quote: keyed(Number) });
```

## Send from your server

`createHub` answers joins on your WebSocket server. `authorize` sees names and keys from an untrusted client.

On the client, import `channels` from `eventradio/websocket` and pass `{ protocol: channels }` to `webSocket`. The default protocol sends no join. If you send `ping`, handle the hub's text `pong` as in the [Bun recipe](docs/recipes.md#a-hub-on-bun). `channels.read` alone expects JSON.

```ts
import { createHub } from "eventradio/server";

const hub = createHub<{ unread: typeof Number }>({
  authorize: (_, event, key) => event === "unread" && key === undefined,
});
// On each new socket: const { message, close } = hub.open(socket, user);
export const updateCount = (count: number) => hub.publish("unread", count);
```

`createStream` returns a standard `Response` for server-sent events.

```ts
import { createStream } from "eventradio/server/sse";

const stream = createStream<{ unread: number }>();
export const fetch = (request: Request) => stream.respond(request);
export const updateCount = (count: number) => stream.publish("unread", count);
```

Use `await updateCount(3)` when the count changes. Neither example sends earlier counts to a new reader. The [server guide](docs/server.md) has a server and client you can run together. It also covers [sending a chat message](docs/server.md#sending-a-chat-message), permission, history and limits.

## Value and status

`unread.on(handle)` sees future events, including equal counts. `unread.value.getSnapshot()` gives you the last value or `undefined` before the first one. `unread.value.subscribe(notify)` calls `notify` when the value changes. Read the snapshot after subscribing and again inside `notify`. Starting a source can call `notify` before `subscribe` returns.

There are two statuses. `live.status.mail` tells you about the connection. `unread.status` tells you about this channel, the part of the feed you asked for. Read either with `getSnapshot()` or watch it with `subscribe`. Neither opens a connection.

| Freshness | What to do                                                                                        |
| --------- | ------------------------------------------------------------------------------------------------- |
| `unknown` | Wait for a value or check with the server. An ordinary decoder makes no claim about completeness. |
| `current` | Show the value. Use `latest(count)` only if one event gives the entire count.                     |
| `stale`   | Hide the old value or label it. Opening a new connection alone cannot fix it.                     |

If each event means “add one”, leave off `latest`. For unnumbered changes, fetch the full count after a break. Watch the channel's `ready` for a join on a new connection and `losses` for breaks even on the same connection. Neither counts missing messages.

For [numbered changes](docs/ordered.md), use `ordered` with `"dense"` for consecutive numbers or `"linked"` if each event names its predecessor. Both can replay missing changes or fetch a snapshot. `on` sees accepted changes. `value` holds `{ at, state }`. If numbers only increase, `"increasing"` drops repeats but cannot prove freshness.

## One connection for many components

Create one client for the app or login. Pass a channel to each component that needs it. The first listener or value subscriber opens the source. The last one to leave gives the channel back after `keepMs` (100 ms by default). A quick remount can reuse the subscription. Calling a stop function twice is safe.

For a count per folder, import `keyed` from `eventradio` and use `unread: keyed(latest(count))`. Listeners on `live.events.mail.unread("Inbox")` share a channel. `unread("Sent")` gets a separate one on the same socket.

The default protocol sends nothing and reads JSON like `{"event":"unread","key":"Inbox","data":3}`. It also accepts `type` in place of `event`, except for `ready`. If the server expects a join, pass `{ protocol: channels }` as the third argument to `webSocket`. This also reserves `joined` and `denied` as control types. [Echo the join id](docs/api.md#channels) before sending data or [write a protocol](docs/recipes.md#your-own-protocol) for your server.

## Local events

Use `local` for events from your own code. Add its `source` alongside any network sources in the same client. Subscribe before sending.

```ts
import { createClient } from "eventradio";
import { local } from "eventradio/local";

const input = local({
  selected(raw: unknown) {
    if (typeof raw !== "string") throw new Error("Expected a folder name.");
    return raw;
  },
});
const live = createClient({ folders: input.source });
live.events.folders.selected.on(console.log);
input.raw("selected", "Inbox"); // Check external input with the decoder.
input.emit("selected", "Sent"); // Skip decoding for a trusted value.
live.end();
```

## Sessions

Create one client per login. `live.pause()` keeps listeners but closes owned connections and detaches from borrowed ones. `live.resume()` checks deadlines and reconnects where needed.

Pass `{ lifecycle: page }` to `createClient` to check connections on return. Use `page({ pauseAfterMs: 0 })` to pause as soon as a tab is hidden. Both come from `eventradio/resume`.

On logout, call `live.end()`. It clears values and aborts `live.signal`. Remove the old screen and private cache entries yourself. [Start a new client](docs/recipes.md#switching-users) for the next login.

## When something goes wrong

- If an owned connection breaks, that source retries. Check `phase` and `retryAt`. A permanent refusal stops retries. A borrowed socket keeps its owner's retry policy. Use [`retryOnReturn`](docs/recipes.md#retrying-after-a-network-return) for one shorter retry after the network returns.
- If your Socket.IO server uses callbacks, [check a heartbeat reply](docs/recipes.md#checking-a-heartbeat-reply) or [confirm a room join and leave](docs/recipes.md#confirming-a-room-with-a-callback). Read `Health.joinFailure` to show a room failure without treating the socket as down.
- For [timed reads beside a query cache](docs/recipes.md#timed-reads-with-a-query-cache), let only one of them run the timer.
- A message that your decoder rejects marks the kept value `stale`. The channel stays joined and takes the next message. An `ordered` channel [starts again](docs/architecture.md#rejected-messages) instead. A bad frame in `read` affects the whole source. After a [channel overflow](docs/architecture.md#limits), dense and linked channels request a snapshot. For unnumbered changes, fetch fresh state yourself.
- A handler that throws does not stop the other listeners. The failed call is never repeated.

Pass `onError` to `createClient` to handle [problems](docs/api.md#problem). Otherwise the message and cause go to `console.error`. The cause can contain private data.

To [trace decisions](docs/debugging.md), make a recorder with `createRecorder()` and pass `{ trace: recorder.trace }` to `createClient`. Read `recorder.read()` or open the panel. Save a report for `npx eventradio mcp report.json`. Without `trace` the client records nothing.

## Example apps

Each app has its own server, sign-in and tests. Clone the repository, then use `bun install` and `bun run dev` in its folder. The people and the data are invented.

| App                                                                                  | Built with                              | Look here for                                                               |
| ------------------------------------------------------------------------------------ | --------------------------------------- | --------------------------------------------------------------------------- |
| [Operations board](https://github.com/avhn/eventradio/tree/main/examples/apps/react) | React, Vite, TanStack Query and the hub | An expired session, one connection for all tabs and a list that loads again |
| [Team chat](https://github.com/avhn/eventradio/tree/main/examples/apps/vue)          | Vue, Vite and the hub                   | Permissions per room, missed messages and drafts that stay with their owner |
| [Shared inbox](https://github.com/avhn/eventradio/tree/main/examples/apps/next)      | Next.js and the event stream            | A page rendered on the server, then live, that survives a deployment        |
| [Market app](https://github.com/avhn/eventradio/tree/main/examples/apps/expo)        | Expo for iOS, Android and the web       | Hundreds of prices in a list, order fills and push hints                    |

The Expo app is tested on the web and bundled for iOS and Android. It has not run on a phone or simulator.

## React Native

Use the [React hooks](docs/recipes.md#sharing-a-client-in-react). Pass `{ lifecycle: native(AppState) }` to follow the app into the background. For server-sent events, supply a streaming `fetch` as in the [Expo recipe](docs/recipes.md#react-native). Use the adapter directly on React Native, not `fromWorker`. `tabs` falls back to the original source without Web Locks or BroadcastChannel.

## Testing without a network

Open and drop a connection yourself. Advance the clock instead of sleeping.

```ts
import { createClient, latest } from "eventradio";
import { fakeClock, testSource } from "eventradio/testing";

const clock = fakeClock([0]);
const mail = testSource({ unread: latest(Number) });
const live = createClient({ mail: mail.source }, { clock, onError: (p) => console.log(p.code) });
const { unread } = live.events.mail;
unread.on(console.log);
mail.at(0).open();
mail.emit("unread", 3);
mail.at(0).down();
console.log(unread.status.getSnapshot().freshness); // stale
clock.advance(125);
mail.at(1).open();
mail.emit("unread", 0);
live.end();
```

See [testing a component](docs/recipes.md#testing-a-component) for the screen during that break. To [repeat a failure](docs/recipes.md#repeating-a-failure), capture test inputs with `record(source, { redact })`. Play them with `replay(recording)` and add `faults(source, plan)` to try the same dropped or repeated events again.

## Contributing

Read the [architecture](docs/architecture.md) and [contributing guide](https://github.com/avhn/eventradio/blob/main/CONTRIBUTING.md). See the [changelog](CHANGELOG.md), [security policy](https://github.com/avhn/eventradio/blob/main/SECURITY.md) and [MIT license](https://github.com/avhn/eventradio/blob/main/LICENSE).
