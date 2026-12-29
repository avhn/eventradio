# Changelog

## 1.1.0

- Use `retryOnReturn` for one shorter retry if an owned connection still fails to open after the network returns.
- Use `heartbeat.immediate` to send the first heartbeat as soon as the source is ready. With Socket.IO, `acks.heartbeat` checks the server's callback and can report round-trip time.
- Use `acks.room` on an owned Socket.IO socket to confirm joins and leaves. Checked rooms honor `keepMs`. A new join can wait for a leave to free space within `joinTimeoutMs`. Check `Health.joinFailure` to show when a room can be retried or access was denied. A denial clears the value.
- Room traffic and valid join answers reset `silenceMs`. Check `onError` for room setup errors and heartbeat checks that return promises.
- The core and several adapters are larger than in 1.0.1, especially `eventradio/socket-io`.
- Fixed: delays longer than one host timer now wait out the full delay.
- Fixed: clocks with fractional milliseconds no longer cause valid deadlines to be rejected or rounded away.
- Existing code needs no change.

## 1.0.1

- Fixed: options that a class defines as getters or methods now count in every source. Before, `signalR`, `fromWorker`, `tabs`, `pusher` and `graphql` ignored some of them, such as an inherited `maxKeys` or `make`. In every socket source, `make` and `ping` can now use `this`.
- Fixed: when the only listener of a SignalR channel is replaced after the connection opens but before the channel joins, the new one no longer gets events that arrived in the same frame as the handshake, even if you also watch the channel's status. With `fromWorker`, or while several tabs share the connection, it can still get them.
- Existing code needs no change.

## 1.0.0

- The public API is stable. You can upgrade within 1.x without rewriting code that uses it. [Compatibility](docs/compatibility.md) lists what needs a major version, which names are deprecated and what CI runs on.
- Slow down what a component shows without writing a selector: `useValue(channel, { everyMs: 200 })` in React, Vue and Svelte, and `createValue` in Solid. The form with a selector stays the same.
- Changed: the age limit of a message counts from the moment it arrives. Before, time spent in your protocol reader or in an earlier listener did not count, so an old message could still be delivered.
- Changed: `ordered` channels with `linked` changes remember every position they have seen across a reconnect. They stay `stale` until a snapshot covers all of them. Before, a server that skipped a change it had already sent could make a value `current`.
- Changed: `eventradio listen --count` exits with 1 when the stream ends before that many events arrive.
- Fixed: an event that a listener or status watcher sends while an earlier one is being delivered can no longer overtake it.
- Fixed: in Vue, a selector that throws after an account switch no longer leaves the previous account's result on the screen.
- Fixed: when several Supabase filters get the same id from the server, the changes for all of them arrive. Before, only those for the last one did.
- Fixed: a Supabase channel that loses its permission during a rate limit clears its private value and stops. Before, it joined again.
- Fixed: a Laravel Reverb cache miss no longer reconnects the source.
- Fixed: a SignalR message in the same frame as the handshake no longer reaches listeners that were added later.
- Fixed: a polling listener that is replaced during delivery no longer holds back the other events of that answer.
- Fixed: a hub join that was replaced or withdrawn no longer gets a late `denied` for the join that took its place.
- Fixed: an event stream whose request was aborted no longer sends the events that were still waiting.
- The [guide for moving](docs/moving.md#one-request-with-one-answer) shows how to stop a redirect from sending a POST twice. The [server guide](docs/server.md#history-and-recovery) asks for a counter as the history epoch, because `Date.now()` can repeat within a millisecond.
- Existing code needs no change. There are no new runtime dependencies.

## 0.9.0

- Move an app that already has a socket. The [guide](docs/moving.md) goes in two steps, first next to your old connection and then in place of it. It covers socket.io-client, reconnecting-websocket, partysocket, EventSource, fetch-event-source and a wrapper of your own. Every step is a tested program.
- Read four [example apps](README.md#example-apps) with React, Vue, Next.js and Expo. Each has its own server, sign-in, failures to try and tests.
- Changed: a tab that shares a connection shows where that connection stands. After a failure every tab reads `waiting` with the same `retryAt`. Before, all of them read `offline`. A tab still reads `offline` after the user leaves its page or the browser freezes it. If you show a text for `offline` only, add one for `waiting`.
- Set only the limits you want to change, such as `limits: { bytes: 65536 }`. The defaults fill in the others. TypeScript code that reads a limit back from its own `Policy` or `Order` object now has to allow for a missing one, for example with `rule.limits?.count ?? 10`.
- `phoenix` and `signalR` accept `heartbeatMs`, the name that `graphql` and the hub already use. `heartbeatIntervalMs` and `keepAliveMs` still work and are deprecated.
- `CredentialRequest` names the argument of every function that reads a token, so one function can serve several sources. `eventradio/server/sse` exports the types `HistoryOptions` and `ServerPosition`.
- A setup error names the option and what to do, for example `market: Set limits.bytes to a positive integer.`
- Changed: `sse` no longer follows a redirect when you send headers of your own, because the next address would receive them too. It reports the redirect and tries again later. Use the final URL, or return `redirect: "follow"` from the endpoint function if you trust where it leads.
- Changed: `sse` and `poll` wait at most 24 hours when a server sends `Retry-After`. Before, one wrong header could stop a source for the rest of the session.
- An `ordered` channel that is still behind after 256 pages of history waits and asks for a snapshot. Before, a broken history endpoint could keep it asking without a pause.
- `createHub` accepts `pendingPerUser`, so one account cannot take every permission check of the hub. See [limits](docs/server.md#limits).
- Fixed: on Node.js an event stream could stay open after the signal of its request aborted, and still deliver events. It happened when a server made a new `Request` for `respond`, for example to end the stream with the login. The [guide](docs/server.md#event-streams) now shows how to do that.
- Fixed: `eventradio listen` printed some control characters from the server as they were. In a few terminals they could clear the screen or hide text.
- Existing code needs no other change. There are no new runtime dependencies.

## 0.8.0

- Changed: a message that your decoder rejects no longer makes its channel leave and join again. Before, everything that arrived in the next 125 to 250 ms was missed. Now the client reports `decode`, counts one loss, marks a kept value `stale` and takes the next message. An `ordered` channel still [starts again](docs/architecture.md#rejected-messages). When you poll, the cursor advances past the rejected message, so one bad entry no longer blocks the list. A rejected snapshot does not keep its ETag, so the next request asks for all of it again.
- Delivery is faster, because each value reads the clock less often. On an Apple M4 Pro with Bun 1.5.0, a WebSocket message for one listener takes about 225 ns in place of 288 ns, and a local event about 94 ns in place of 170 ns. See [what delivery costs](docs/benchmarks.md).
- A keyed lookup such as `quote("NOVA")` returns the same channel object while the channel is in use. You can use it as a dependency of a React effect.
- `webSocket`, `sse`, `graphql`, `phoenix` and `pusher` accept an address such as `/live` in a page, as `signalR` already did.
- A default WebSocket frame with `data` can name its event in `type` in place of `event`.
- `phoenix` accepts `heartbeatIntervalMs`.
- Fixed: Vite 8 no longer prints a warning about `useInstanceInfo` when an app imports `eventradio/vue`.
- Fixed: the MCP server for saved traces gave the version number of an older release.
- Existing code needs no change. There are no new runtime dependencies.

## 0.7.0

- Listen to a server you already run. `eventradio/graphql` follows GraphQL subscriptions over `graphql-transport-ws`. `eventradio/phoenix` joins Phoenix channels and Supabase Realtime. `eventradio/pusher` speaks Pusher protocol 7, the protocol that Laravel Reverb and Soketi serve. `eventradio/signalr` connects to ASP.NET Core SignalR hubs with JSON. See [Protocols](docs/protocols.md) for logins and limits.
- Keep the listeners, status and bindings you use now. Listeners of one channel share one subscription, which is made again after a reconnect. Each source retries with back-off, can ask for new credentials after a refused login, marks values stale after a break and checks input with your decoders. All four work with `fromWorker` and `tabs`.
- A server can refuse or end one channel while the others keep running.
- Changed: a queue now holds 4096 items by default instead of 256. The limits of 262144 bytes and five seconds are the same. A busy server can pack more than 256 small messages into one frame.
- Changed: tabs share a connection only with tabs that use the same relay format, and this version has a new one. While you deploy it, old and new tabs open one connection each.
- Fixed: a server-sent events connection that ended after only a comment, a `retry` line or a blank line forgot its last event id. The next connection then started without `Last-Event-ID` and could miss events.
- Fixed: a frame that a custom WebSocket or Socket.IO protocol splits into several values was charged in full for each value. A list that waited for a join or a slow listener could then report `overflow` too early.
- Existing code needs no change. You pay for a new source only when you import it. The core grows by about 0.6 kB. There are no new runtime dependencies.

## 0.6.0

- [Serve your own WebSocket](docs/server.md) with `createHub` from `eventradio/server`. It publishes to the same event map the client uses, checks every join and closes clients that read too slowly or send too much. There are recipes for Bun, Node.js, Deno and Cloudflare Durable Objects.
- Turn on `history` to number the changes of each channel. An `ordered` channel can then replay what it missed or load a snapshot over HTTP. A shared store can replace the memory.
- Send server-sent events with `createStream` from `eventradio/server/sse`. It returns a standard `Response` and continues from `Last-Event-ID`. It says so when the history no longer reaches back.
- Nothing changes for existing programs. There are no new runtime dependencies.

## 0.5.0

- [Show live values and status](docs/recipes.md#framework-bindings) with Vue refs, Svelte stores, Solid accessors and Angular signals. Use the matching event binding when you need every event instead of the latest value.
- Pass a changing channel and let the binding release its subscription. Server rendering opens no connection. On Angular, subscriptions attach after the next browser render callback.
- React hooks now accept `null` or `undefined` and clear a signed-out login's values without waiting for another event.
- Existing imports still work. Frameworks are optional peers. There are no new runtime dependencies.

## 0.4.0

- Use a synchronous Standard Schema v1 validator as a decoder with `schema`. Listeners receive the validator's output. Problems omit raw field values and validator messages. A shortened path may include dictionary keys.
- Run a connection and frame parsing in a dedicated browser worker with `fromWorker` and `serveWorker`. The page calls listeners and retries owned attempts. Borrowed adapters keep their owner's policy in the worker. Move decoding to the worker when it helps.
- Elect one owner per source and login within a browser storage partition with `tabs`. Each tab decodes its own input. If either Web Locks or BroadcastChannel is missing, each tab connects directly. After takeover, a retained value stays stale until a complete value arrives or ordered recovery proves it current. The old connection can overlap the new one until it closes.
- Existing imports and behavior are unchanged. There are no new runtime dependencies.

## 0.3.0

Ordered rules and tracing use the existing `createClient` and channel listener APIs. There are no new runtime dependencies.

- Use [ordered events](docs/ordered.md) to catch up after a gap. If the server sends consecutive numbers or links each change to the previous one, replay missing changes or fetch a snapshot. If numbers only increase, drop repeats without claiming the history is complete.
- Start with a saved position and state. Show them as stale until the server confirms coverage. A snapshot updates the value without calling change handlers.
- Pass `trace` to `createClient` to [see why a channel went stale](docs/debugging.md). Keep a bounded history without payloads or channel keys. Inspect it in a page or in TanStack Devtools.
- Run `npx eventradio listen URL` to inspect a WebSocket or server-sent events. Use `npx eventradio mcp report.json` to answer read-only questions about a saved trace.
- [Record test inputs](docs/recipes.md#repeating-a-failure) with a redactor and play them back on the fake clock. Use a seed to repeat drops, duplicates, delays, swaps, corrupt inputs and disconnects.
- Fixed: conditional polling no longer keeps an ETag from an answer without a change for a subscribed event. Before, the next request could get a 304 and miss the first value.

## 0.2.0

You can keep your 0.1.0 imports and listeners. There are no breaking changes or new runtime dependencies.

- Listen on a Socket.IO socket your app already owns. Pass a factory instead to let eventradio open and reconnect it. Use the same rules for rooms, login and heartbeats as on a WebSocket.
- Poll one request at a time. Choose the next delay from each answer, honor `Retry-After` and keep a cursor or an ETag. You can switch to server-sent events without changing listeners.
- Pass `lifecycle` to `createClient` to follow a page or React Native app into the background and check connections on return.
- Forward push hints from your service worker to open windows. Each page accepts only hints for its login. Use them to check for changes, not as the changes themselves.
- Batch events into one invalidation of matching TanStack Query 5 keys. Ask Query to refresh eligible active queries after a break even if no new event arrives.
- Read a store through an `update` channel without taking over its lifetime. Report freshness separately from the value.
- Check your own adapter with `checkAdapter`. Register the named checks with your test runner.

## 0.1.0

- Receive typed events from WebSockets, server-sent events and local code in one client. Each source connects and retries independently. Bring your own message format or write an adapter for another source.
- Share a subscription across listeners. Read the latest value and see whether it is current, stale or unknown. Use `latest` when each message replaces the whole value and `keyed` for separate rooms or symbols.
- Read credentials on every attempt, wait for the server to be ready and choose which failures end retries. Pause and resume a session or end it on logout.
- Use `useEvent`, `useValue` and `useStatus` in React. Slow down a busy display without skipping calls to event listeners.
- Test connection failures, late answers and retries with `testSource` and `fakeClock`. The package has no runtime dependencies. React is an optional peer.

This release has no Socket.IO, push, polling, sequence checks, reordering or replay. Fetch a fresh copy after a break if your server only sends changes.
