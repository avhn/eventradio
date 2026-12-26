<h1 align="center"><picture><source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/avhn/eventradio/main/.github/assets/name-dark.svg"><img src="https://raw.githubusercontent.com/avhn/eventradio/main/.github/assets/name.svg" width="320" alt="eventradio"></picture></h1>

<p align="center">
  Receive typed live events in web and mobile apps.
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/eventradio"><img alt="npm" src="https://img.shields.io/npm/v/eventradio?color=0a7f7d"></a>
  <a href="https://github.com/avhn/eventradio/actions/workflows/ci.yml"><img alt="CI" src="https://img.shields.io/github/actions/workflow/status/avhn/eventradio/ci.yml?branch=main&label=ci&color=0a7f7d"></a>
  <a href="https://github.com/avhn/eventradio/blob/main/LICENSE"><img alt="License" src="https://img.shields.io/github/license/avhn/eventradio?color=0a7f7d"></a>
  <a href="#size"><img alt="Core: 6.2 kB gzip" src="https://img.shields.io/badge/core-6.2%20kB%20gzip-0a7f7d"></a>
  <a href="#size"><img alt="Runtime dependencies: 0" src="https://img.shields.io/badge/dependencies-0-0a7f7d"></a>
</p>

**Share one subscription between the inbox and its unread badge.** Both can read the same count and see when it goes stale. If the mail socket drops, the other sources keep running.

Use `live.events.mail.unread.on(showCount)` whether the count comes from a WebSocket, Socket.IO or polling. Change the source without changing the listener.

[Try the demo](https://avhn.github.io/eventradio/), [find your source](#size) or [start with a socket you already have](docs/moving.md).

## Install

Run `npm install eventradio` or `bun add eventradio`. The package ships ES modules and TypeScript types with no runtime dependencies. Only `eventradio/react` needs React, version 18 or newer.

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

## Value and status

`unread.on(handle)` sees future events, including equal counts. `unread.value.getSnapshot()` gives you the last value or `undefined` before the first one. `unread.value.subscribe(notify)` calls `notify` when the value changes. Read the snapshot after subscribing and again inside `notify`. Starting a source can call `notify` before `subscribe` returns.

There are two statuses. `live.status.mail` tells you about the connection. `unread.status` tells you about this channel, the part of the feed you asked for. Read either with `getSnapshot()` or watch it with `subscribe`. Neither opens a connection.

| Freshness | What to do                                                                                        |
| --------- | ------------------------------------------------------------------------------------------------- |
| `unknown` | Wait for a value or check with the server. An ordinary decoder makes no claim about completeness. |
| `current` | Show the value. Use `latest(count)` only if one event gives the entire count.                     |
| `stale`   | Hide the old value or label it. Opening a new connection alone cannot fix it.                     |

If the server sends changes such as “add one”, leave off `latest`. Fetch the full count again after a break. Watch `ready` for a join on a new connection and `losses` for breaks even on the same connection. Neither tells you how many messages you missed.

## One connection for many components

Create one client for the app or login. Pass a channel to each component that needs it. The first listener or value subscriber opens the source. The last one to leave gives the channel back after `keepMs` (100 ms by default). A quick remount can reuse the subscription. Calling a stop function twice is safe.

For a feed with many rooms, use `keyed`. The two listeners below share one request for the harbor. A different station gets its own request on the same socket.

```ts
import { createClient, keyed } from "eventradio";
import { channels, webSocket } from "eventradio/websocket";

function text(raw: unknown) {
  if (typeof raw !== "string") throw new Error("Expected a weather warning.");
  return raw;
}

const weather = webSocket(
  "wss://weather.example/live",
  { warning: keyed(text) },
  { protocol: channels },
);
const live = createClient({ weather });
const { warning } = live.events.weather;
const stopLog = warning("harbor").on(console.log);
const stopAlert = warning("harbor").on(console.warn);
```

With [`channels`](docs/api.md#channels), answer `{"join":"warning","key":"harbor","id":1}` with `{"type":"joined","id":1}` before sending data. Echo the actual request id. The default protocol sends nothing and accepts JSON like `{"event":"warning","key":"harbor","data":"Fog"}`.

For a different format, [write a protocol](docs/recipes.md#your-own-protocol). Its `read` function can return several packets or ignore a frame. WebSocket gives it text or binary data. Socket.IO gives it `[name, ...args]`.

## Size

Choose the imports you need. Each row measures a separate minified browser bundle after gzip, without React. Shared code can appear in several rows. The last row measures two imports together.

| Import                        |       Size | Use it to                                                                                                             |
| ----------------------------- | ---------: | --------------------------------------------------------------------------------------------------------------------- |
| `eventradio`                  | 6246 bytes | [Create a client](docs/api.md#createclient) and describe the events.                                                  |
| `eventradio/websocket`        | 2382 bytes | [Listen on a WebSocket](#quick-start) with `webSocket(url, events)`.                                                  |
| `eventradio/socket-io`        | 2445 bytes | [Borrow a socket](docs/moving.md) with `socketIO(socket, events)` or pass a factory.                                  |
| `eventradio/sse`              | 2850 bytes | [Read an HTTP stream](docs/recipes.md#server-sent-events) with `sse(url, events)`.                                    |
| `eventradio/poll`             | 1694 bytes | [Choose the next delay](docs/recipes.md#from-polling-to-server-sent-events) with `poll(request, events)`.             |
| `eventradio/local`            |  416 bytes | [Send local events](#local-events) with `local(events)`.                                                              |
| `eventradio/store`            |  966 bytes | [Read a snapshot](docs/recipes.md#borrowing-a-store) with `fromStore(store)`.                                         |
| `eventradio/react`            | 1235 bytes | [Show a value](docs/recipes.md#sharing-a-client-in-react) with `useValue(channel)`.                                   |
| `eventradio/resume`           |  908 bytes | [Follow a page or app](docs/recipes.md#returning-to-the-app) with `page` or `native(AppState)`.                       |
| `eventradio/push`             |  916 bytes | [Listen for hints](docs/recipes.md#push-hints) with `push(listen, { audience })`.                                     |
| `eventradio/push/worker`      |  462 bytes | [Forward a hint](docs/recipes.md#in-the-service-worker) with `handlePush` and `forwardPush`.                          |
| `eventradio/query`            | 2178 bytes | [Refresh TanStack Query 5 keys](docs/recipes.md#refreshing-a-tanstack-query-key) with `refetch(channel, cache, key)`. |
| `eventradio/testing`          | 1001 bytes | [Test a reconnect](#testing-without-a-network) with `testSource` and `fakeClock`.                                     |
| `eventradio/testing/contract` | 7866 bytes | [Test your adapter](docs/api.md#checkadapter) with `checkAdapter(make)`.                                              |
| `createClient` + `webSocket`  | 7642 bytes | Run the [quick start](#quick-start).                                                                                  |

CI checks these sizes and that unused imports add nothing to the core. See the [API reference](docs/api.md) for all options and the [recipes](docs/recipes.md) for complete files.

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

- If an owned connection breaks, that source retries. Check `phase` and `retryAt`. A permanent refusal stops retries. A borrowed socket keeps its owner's retry policy.
- A quiet connection stays open by default. Set `silenceMs` only if you expect regular traffic, or use a heartbeat.
- A break in coverage means a channel may have missed an update. Even on an open connection, a bad payload counts as a break for its channel. A bad frame in `read` affects the whole source. After [an overflow](docs/architecture.md#limits), fetch fresh state.
- A handler that throws does not stop the other listeners. The failed call is never repeated.

Pass `onError` as an option to `createClient` to handle [problems](docs/api.md#problem). Without it the message and original cause go to `console.error`. The cause can contain private data.

## React

`useEvent` runs a handler for each event. `useValue` reads the latest value. `useStatus` watches a status. Server rendering opens nothing and starts with an empty value and idle status.

To slow down a busy display, use `useValue(channel, n => n, { everyMs: 200 })`. Other listeners still get each event. A slowed value can be older than the newest one, so do not label it `current`. Outside React, use [`sampled`](docs/api.md#sampled). See the [shared inbox](docs/recipes.md#sharing-a-client-in-react).

## React Native

Use the same hooks. Pass `{ lifecycle: native(AppState) }` to follow the app into the background. For server-sent events, supply a streaming `fetch` as in the [Expo recipe](docs/recipes.md#react-native). We have not tested on a physical phone.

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

See [testing a component](docs/recipes.md#testing-a-component) for the screen during that break. To check a custom adapter, register each `{ name, run }` from `checkAdapter(make)` with your test runner.

## Speed

See [measurements and code](docs/benchmarks.md) for the cost of parsing, checking and delivering a message to one or more listeners.

## Next

We plan to add sequence checks, gap detection, replay and tools to inspect delivery. For now, fetch a fresh copy after a break. Send commands and merge partial changes in your app.

## Contributing

Read the [architecture](docs/architecture.md) and [contributing guide](https://github.com/avhn/eventradio/blob/main/CONTRIBUTING.md). See the [changelog](CHANGELOG.md), [security policy](https://github.com/avhn/eventradio/blob/main/SECURITY.md) and [MIT license](https://github.com/avhn/eventradio/blob/main/LICENSE).
