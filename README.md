<h1 align="center"><picture><source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/avhn/eventradio/main/.github/assets/name-dark.svg"><img src="https://raw.githubusercontent.com/avhn/eventradio/main/.github/assets/name.svg" width="320" alt="eventradio"></picture></h1>

<p align="center">
  Typed live events from WebSockets, server-sent events and local code, for web and mobile apps.
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/eventradio"><img alt="npm" src="https://img.shields.io/npm/v/eventradio?color=0a7f7d"></a>
  <a href="https://github.com/avhn/eventradio/actions/workflows/ci.yml"><img alt="CI" src="https://img.shields.io/github/actions/workflow/status/avhn/eventradio/ci.yml?branch=main&label=ci&color=0a7f7d"></a>
  <a href="https://github.com/avhn/eventradio/blob/main/LICENSE"><img alt="License" src="https://img.shields.io/github/license/avhn/eventradio?color=0a7f7d"></a>
  <a href="#size"><img alt="Core: 6.1 kB gzip" src="https://img.shields.io/badge/core-6.1%20kB%20gzip-0a7f7d"></a>
  <a href="#size"><img alt="Runtime dependencies: 0" src="https://img.shields.io/badge/dependencies-0-0a7f7d"></a>
</p>

The inbox opens a socket. The unread badge opens another one, and each reconnects in its own way. When the network comes back, the inbox shows new mail and the badge still says zero.

**eventradio shares one connection per source and tells you when a value may be out of date.** Give it your message format and a function that checks each value. It reconnects, asks for the channels again and keeps the other sources running. Use a listener in TypeScript or a hook in React.

[Try the demo](https://avhn.github.io/eventradio/) or go to the [recipes](docs/recipes.md) and the [API reference](docs/api.md).

## Install

Run `npm install eventradio` or `bun add eventradio`. The package ships ES modules and TypeScript types. Only `eventradio/react` needs React, version 18 or newer.

## Quick start

Save this as `server.ts` and run `bun server.ts`. It sends the unread count once a second to every connected client.

```ts
const server = Bun.serve({
  hostname: "127.0.0.1",
  port: 3000,
  fetch(request, server) {
    if (!server.upgrade(request)) return new Response(null, { status: 400 });
  },
  websocket: {
    open(socket) {
      socket.subscribe("mail");
    },
    message() {},
  },
});
let count = 0;
setInterval(() => server.publish("mail", JSON.stringify({ event: "unread", data: ++count })), 1000);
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

Stop the server, then start it again. The client logs `mail has no connection. Retrying.` and the listener prints new counts without a second call to `on`. Call `stop()` to remove it.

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

`unread.on(handle)` sees future events, including equal counts. `unread.value.getSnapshot()` gives you the last value or `undefined` before the first one. `unread.value.subscribe(notify)` calls `notify` when the value changes. Read the snapshot inside it.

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

## WebSocket with your own message format

For a server that sends a line of text per message, map the frame to an event. The decoder checks its data. Throw on bad input. TypeScript alone cannot check what came over the wire.

```ts
import { webSocket } from "eventradio/websocket";

function line(raw: unknown) {
  if (typeof raw !== "string") throw new Error("Expected a line of text.");
  return raw;
}

const chat = webSocket(
  "wss://chat.example/lines",
  { line },
  { protocol: { read: (frame) => ({ event: "line", data: frame }) } },
);
```

`read` can return several packets or `undefined` to ignore a message. See [your own protocol](docs/recipes.md#your-own-protocol) for login, a first snapshot, rooms and heartbeats.

## Server-sent events with a token

Use `sse` for an HTTP response with `Content-Type: text/event-stream`. Each decoder gets text. An event without a name goes to `message`. Pass an endpoint function to read the token on every attempt.

```ts
import { sse } from "eventradio/sse";

function notices(token: (signal: AbortSignal, refresh: boolean) => Promise<string>) {
  return sse(
    async ({ signal, refresh }) => ({
      url: "https://inbox.example/events",
      headers: { Authorization: `Bearer ${await token(signal, refresh)}` },
    }),
    { message: String, alert: String },
    { classify: (status) => (status === 401 ? "refresh" : status === 403 ? "refused" : "retry") },
  );
}
```

Here a 401 asks for a fresh token. A 403 ends retries. Choose the meanings your server uses. The stream shares one `Last-Event-ID` across names. Your server decides what to send after it.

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

- **Log out:** call `live.end()`. It stops the connections, removes listeners, clears values and aborts `live.signal`. Remove the old screen and clear any copies you kept.
- **Switch user:** end the previous client first. Make a new client and new [local inputs](docs/api.md#local) for the next login. See [switching users](docs/recipes.md#switching-users).
- **Pause:** call `live.pause()` to disconnect and keep the listeners. Call `live.resume()` to check deadlines and reconnect where needed. An ended client cannot resume.

## When something goes wrong

| What happened                         | What eventradio does                                                         | What you can do                                                         |
| ------------------------------------- | ---------------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| A socket closes or a stream breaks    | Retries that source with a growing, randomized delay.                        | Watch `phase` and `retryAt`. Check the endpoint.                        |
| The server goes quiet                 | Keeps the connection open by default.                                        | Set `silenceMs` only if you expect regular traffic, or use a heartbeat. |
| A login or join is refused            | Stops trying the refused source or channel.                                  | Check permissions. Classify a permanent refusal as `refused`.           |
| A decoder throws                      | Reports `decode`, marks the channel stale and tries to join again.           | Check the payload. A bad frame in `read` affects the whole socket.      |
| A queue fills or input waits too long | Reports `overflow` and starts the affected subscription or connection again. | Check [the limits](docs/architecture.md#limits) and fetch fresh state.  |
| A listener throws                     | Reports `listener` and continues with the others.                            | Fix the listener. The failed call is never repeated.                    |

Pass `onError` as an option to `createClient` to handle [problems](docs/api.md#problem). Without it the message and original cause go to `console.error`. The cause can contain private data.

## React

`useEvent` runs a handler for each event. `useValue` reads the latest value. `useStatus` watches a status. Server rendering opens nothing and starts with an empty value and idle status.

To slow down a busy display, use `useValue(channel, n => n, { everyMs: 200 })`. Other listeners still get each event. A slowed value can be older than the newest one, so do not label it `current`. Outside React, use [`sampled`](docs/api.md#sampled). See the [shared inbox](docs/recipes.md#sharing-a-client-in-react).

## React Native

Use the same hooks. For server-sent events, pass a streaming `fetch` explicitly. The [Expo recipe](docs/recipes.md#react-native) uses `expo/fetch`. Connect pause and resume to your app's own background and foreground events.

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

See [testing a component](docs/recipes.md#testing-a-component) for the screen during that break.

## Speed

On an Apple M4 Pro with Bun 1.5.0, a small JSON WebSocket message took 241.3 nanoseconds to parse and deliver to one listener. A plain `Map` of `Set`s with JSON parsing took 51.1 nanoseconds. Neither includes the network or rendering. [Measurements and code](docs/benchmarks.md).

## Size

Each row is a separate browser bundle, minified and gzipped, without React. Shared code can appear in several rows. The last row measures the two imports together.

| Import                       |       Size |
| ---------------------------- | ---------: |
| `eventradio`                 | 6051 bytes |
| `eventradio/local`           |  416 bytes |
| `eventradio/websocket`       | 2388 bytes |
| `eventradio/sse`             | 2852 bytes |
| `eventradio/react`           | 1335 bytes |
| `eventradio/testing`         | 1003 bytes |
| `createClient` + `webSocket` | 7488 bytes |

There are no runtime dependencies. CI checks the table, the size budgets and that unused entry points add nothing to the core.

## What it does not do yet

Version 0.1.0 has no Socket.IO, push or polling source. It does not check sequence numbers, put events back in order, remove duplicates or replay a gap. It receives events. Keep sending commands and merging partial changes in your app.

## Next

- Socket.IO, push, polling, automatic resume and query refreshes.
- Ordering, gap detection, replay and tools to inspect delivery.

## Contributing

Read the [architecture](docs/architecture.md) and [contributing guide](https://github.com/avhn/eventradio/blob/main/CONTRIBUTING.md). See the [changelog](CHANGELOG.md), [security policy](https://github.com/avhn/eventradio/blob/main/SECURITY.md) and [MIT license](https://github.com/avhn/eventradio/blob/main/LICENSE).
