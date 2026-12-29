# Architecture

An inbox and a badge can listen to the same unread count. They should agree even when one mounts later, the network goes down or the user signs out in the middle of a message. Three lifetimes matter here.

| Lifetime   | What it owns                                                                | Where it ends                                           |
| ---------- | --------------------------------------------------------------------------- | ------------------------------------------------------- |
| Session    | One client, its clock, its sources and the listeners for one login          | `end()`                                                 |
| Connection | One source's current link to its server and its subscriptions               | Disconnect, replacement, pause or release               |
| Channel    | The value, status and listeners for one source, event name and optional key | Release after the last listener, refusal or session end |

A channel can outlive several connections. An attempt to open a connection can end before the server accepts a single channel.

## From a listener to the server

`createClient` binds each source name to separate state in `src/source.ts`. Two sources can use the same URL and still have separate connections, retry times and failures. Creating a client, looking up a keyed channel and reading a snapshot do no network work.

1. `channel.on` and `channel.value.subscribe` ask for data. The first such listener opens the source if needed. `channel.status.subscribe` and a source status watcher never ask for data.
2. An [adapter](api.md#adapter) makes a link for this attempt. The source installs cleanup before calling `start`. For WebSocket, owned Socket.IO and server-sent events the endpoint function runs again on every attempt. Its signal belongs to that attempt.
3. The adapter calls `attempt.ready(join)` when the connection can take subscriptions. The source increments `ready` and asks for the channels that still have listeners. Each request gets a new id and a [sink](api.md#sink), the callbacks for that join alone.
4. `sink.joined()` confirms that the subscription covers new changes. An ordinary channel becomes active. A dense or linked channel starts recovery. `sink.receive` passes input to the channel. A late callback for an old join cannot write through a new one. Keep the original sink in the callback.
5. The last listener to leave stops delivery. On a connected source the subscription normally stays for `keepMs` (100 ms). A quick remount can take it back. A message skipped during the wait breaks coverage. After release the value is cleared. With no channels left the source can close.

## Who owns the connection

An owned link lets eventradio reconnect and check its health. A borrowed link attaches to a client the app controls. On `down()` the source can wait in `offline` for that client to come back. Its adapter must detach its callbacks without closing the borrowed client. Do not put a second retry loop around an owned source.

`webSocket` always owns its socket. [Socket.IO](recipes.md#socketio-prices-in-rooms) uses the first argument to choose the owner. A namespace socket belongs to the app. A factory must return a fresh socket with its own Manager. The adapter turns off that Manager's reconnection and the source retries, even after `io server disconnect`.

A borrowed Socket.IO socket keeps its settings. While it is active the adapter waits for the Manager. If it is inactive, `needsOwner` can tell the app to act. Only a successful connection resets this notice. The adapter can retry attaching its listeners, but never starts or closes the borrowed connection. See [moving an existing app](moving.md).

[Checked Socket.IO rooms](recipes.md#confirming-a-room-with-a-callback) require a direct owned socket. The same source tracks when input arrived, holds it until the join is confirmed and checks the leave before reusing the room. This is not available on a borrowed socket or through the tab and worker relays.

## Servers you already have

The [GraphQL, Phoenix, Pusher and SignalR sources](protocols.md) are owned sources on the same contract. `src/socket-link.ts` opens the socket, checks its size limits and closes it. Each protocol adds its handshake, joins and answers.

A server can answer for one channel without closing the connection. It can accept it, refuse it, end it or ask for a retry. Phoenix and Pusher put several events on one server channel. `src/rooms.ts` keeps them together. They share one join, one retry time and one refusal, and all of them change before the first listener is told. A refusal is kept for the rest of the login. Worker and tab sources relay these answers to each page.

## A connection in a worker

The [page](recipes.md#running-a-source-in-a-worker) opens a dedicated worker on demand. The worker runs the adapter and parses frames. The page supplies a token if requested and owns subscriptions, channel state and listeners. The page retries owned attempts and starts a fresh worker for each. A borrowed adapter keeps its owner's connection policy inside the worker.

By default the worker sends raw samples for the page to decode. Raw samples must support structured cloning. With `decode: "worker"`, cloning must preserve the decoded output instead. Keys, projections and freshness still belong to the page. Samples and control replies cross the port in order. Copying them costs time, so measure with the frames your app receives.

## A connection shared by tabs

On HTTPS or localhost, open the same app in two tabs in the same browser. For one [source and account](recipes.md#sharing-a-connection-between-tabs) in that storage partition, Web Locks elect one owner. The owner shares upstream joins for the same channel and relays raw input over BroadcastChannel. Every tab, including the owner, decodes its own inputs and keeps its values, channel status, recovery and listeners. This also applies when the shared connection runs in a worker. If either browser API is missing, each tab connects directly.

The owner also tells the other tabs where its connection stands. After a failure every tab reads `waiting` with the same `retryAt`. While a tab looks for an owner it reads `connecting`. It reads `offline` after the user leaves its page or the browser freezes it, until the page returns.

When the owner closes, freezes or stops answering, another listening tab can take over and rejoin. The old connection can overlap the new one until it closes. A retained value stays stale until a complete value arrives or ordered recovery proves it current.

## Phase and freshness

The connection phase tells you when the server can take requests. The channel phase tells you whether it has accepted this subscription. Freshness tells you whether the value is complete. Read [Connection](api.md#connection) and [Health](api.md#health) separately.

| What happens                      | Connection phase | Channel phase | Freshness with `latest` |
| --------------------------------- | ---------------- | ------------- | ----------------------- |
| Only a status watcher             | `idle`           | `idle`        | `unknown`               |
| Waiting for login                 | `connecting`     | `waiting`     | `unknown`               |
| Waiting for the first join answer | `open`           | `joining`     | `unknown`               |
| First join accepted               | `open`           | `active`      | `unknown`               |
| A complete count arrives          | `open`           | `active`      | `current`               |
| Connection breaks                 | `waiting`        | `waiting`     | `stale`                 |
| New join accepted                 | `open`           | `active`      | `stale`                 |
| A new complete count arrives      | `open`           | `active`      | `current`               |

A plain decoder publishes an event and its value with `unknown` freshness. It cannot say whether a previous change is missing. `latest(decode)` says each event replaces the whole value. An optional second function can mark a decoded value `stale` by returning false. It still reaches listeners. Throw in the decoder to reject invalid input instead. [Rejected messages](#rejected-messages) shows what happens then.

A channel's `ready` records the connection number of its last successful join. A rejoin on the same connection can keep that number. Watch `losses` too if every break matters. On a break the last value may stay visible, so read freshness before displaying it. A permanent refusal clears the affected value. Neither a new join nor an SSE id proves that a gap was filled.

A checked room that fails to join stays `waiting` with `Health.joinFailure`. The connection can stay `open`. A new connection may retry a `retryable` room with listeners, but not a `denied` room. A denial clears the value and sets freshness to `unknown` before listeners run. Nothing is retried on the same connection until all event or value listeners leave and a new listener starts a new opening. Read `joinFailure` before showing room content.

## Delivery

`src/protocol.ts` reads a socket frame once and routes packets by event and key. A protocol can ask for a first snapshot with `hello` and hold packets until `ready`. A WebSocket login frame goes first and makes waiting for ready the default. Early input belongs only to that attempt. It drains in order before pending join writes. With confirmations enabled, data for an unconfirmed join is a loss. Answer by id when an old and a new request can have the same name.

Socket.IO can deliver buffered events before `connect`. The adapter installs a listener before connecting and holds early input until the namespace and protocol are ready. After a disconnect it replaces that listener. A late call to the old one cannot deliver into the new connection. Use a separate socket per login. The adapter cannot tell which user a message in the socket's own buffer belongs to.

`src/parser.ts` reads one HTTP response as bytes. It keeps partial lines across chunks, joins `data` lines with a newline and dispatches at a blank line. A block without a name uses `message`. The resume id belongs to the whole stream, even when nobody wants the event that set it. A new login starts without the old id.

`src/dispatch.ts` checks the input once per delivery, before calling listeners. The decoder must finish synchronously. Undefined is reserved for an empty value. A thrown error, an undefined result or a promise breaks coverage. The channel reports `decode`. Whether it stays joined depends on [what failed](#rejected-messages). If the frame itself cannot be read, the source retries the connection instead.

The channel publishes value and status before calling event handlers. Store subscribers then read the latest snapshot. Equal values by `Object.is` need no value notification. For ordinary event rules, handlers still get equal events. `getSnapshot()` returns the same object until a change and never checks a clock. Treat snapshots and events as immutable.

`src/list.ts` walks registrations in place. Removing one takes effect immediately. A listener added during that walk waits for the next publication. A throw or a rejected promise goes to the listener's `onError`, the client's `onError` or the console. A failed call is never retried. The dispatcher does not wait for a listener's promise. If a handler sends another event on the same channel, the new input waits behind this delivery.

## Framework bindings

The [framework entry points](recipes.md#framework-bindings) read the same channel stores and events as a direct consumer. Each framework decides when it is safe to attach and when to release. Equivalent handles for the same source, event and key keep the same registration.

Ending a session clears the displayed value and updates the status even without a final store notification. React, Vue, Svelte and Angular observe the session's abort signal through `src/binding.ts` and remove that observer with the store subscription. Solid uses the same idle status helper but registers a shared session reset job.

## Ordered delivery

An [ordered rule](ordered.md) belongs to one channel, not one listener. A position is a sequence number in an epoch. Increasing mode remembers the highest accepted position and drops repeats and older events. It gives no evidence that the value is complete.

Dense and linked modes keep a position and state together. They also remember the highest position they know they must reach. If the next change follows the current pair, `apply` computes a new state. The channel commits the pair before calling `on`. If a change jumps ahead, the channel marks the value stale before notifying anyone. The connection can stay `open` while the channel is `recovering`.

`src/recovery.ts` starts one request after the join is confirmed. With a usable pair and a history reader it can ask for a replay. Otherwise it asks for a snapshot. Live changes wait by position. Linked changes also point back to their predecessors. The channel can follow these links without visiting every number between two positions.

`src/replay.ts` checks each page independently against the first page's head. A live change cannot hide a missing page item. Each complete page can commit changes in order and free space for the next one. If 256 pages and the waiting live changes leave a gap, the channel backs off and requests a snapshot. A snapshot replaces the pair without sending a change. A snapshot behind a known change needs an unbroken chain of waiting changes to reach it.

Replies and live changes use the same queue in `src/dispatch.ts`. The channel checks for more input after each delivery. Only after reaching every known position without another gap does it become `active` and `current`. A disconnect cancels the request. A late answer cannot replace a newer recovery. Release clears the pair but keeps the known positions until the session ends.

## Polling

One [polling source](recipes.md#from-polling-to-server-sent-events) runs one request at a time. Each call has its own signal and `connectTimeoutMs`. Pause or timeout aborts the request. Even if it ignores the signal, the next call waits for it to settle. While it holds that slot, `retryAt` can be null. A late answer frees the slot but cannot publish a value.

The first successful answer opens the source, even on a 304. Later answers keep the same `ready` number. `nextMs` counts from the answer, not the start of the request. The client caps `Retry-After` at 24 hours and uses the longer of that wait and `nextMs`. Returning from sleep cannot shorten this wait or cause a burst of missed polls.

One cursor covers the whole source. Changes go to subscribed channels in list order. The cursor can advance past an unsubscribed event without decoding it. Adding a listener later does not recover that event. Keep a listener for each event you need. A listener's promise is not an acknowledgement. If you need to record which operations finished, keep that position in your app.

If an ordinary decoder throws or returns `undefined` and the subscription stays active, delivery continues. The stream cursor can advance past the rejected item. If an `ordered` decoder rejects a change, the channel must rejoin. Delivery stops at that item and the next poll uses the old stream cursor. A pause or lost subscription during delivery also prevents the cursor from advancing.

Earlier items can arrive again on retry. Accept valid repeats in the decoder. Do not throw or return `undefined` to skip a repeat, because that marks the value stale. Check the operation id in the listener before applying a side effect. `equal` compares only with the last raw input delivered for that event in the same subscription.

For snapshots, `conditional: true` drops an ETag when the subscription it covered is released. A 304 or an answer without `change` keeps the ETag, even with `cursor: null`. A replacement ETag is retained only if the answer covers at least one subscribed value and no decoder rejects it. After a rejected message the next request has no ETag, so the server sends the snapshot again. `equal` does not compare with a rejected input either. Neither a 304 nor an unchanged input proves a stale value current.

## Borrowed stores

[fromStore](api.md#fromstore) subscribes before reading a snapshot. That read can publish a value before the first subscription returns. A later listener gets no replay. If another notification arrives during a read, it discards that result and reads again. During `keepMs` without listeners it remembers a change without reading. A returning listener gets the new snapshot, not a queue of intermediate values.

The `update` channel compares decoded values with `Object.is`. An equal value can still change freshness. Only a positive `current` check proves the value current. A negative check means `stale` and no check means `unknown`. A snapshot that `decode` rejects is read again after the next notification or for a new subscription. Detaching never stops the store.

## Push and query refreshes

A [push hint](recipes.md#push-hints) names a login and an operation. The worker forwards only these two identifiers to all same-origin windows. The page checks the sender and origin. The source ignores a different audience before checking for repeats. The default window remembers up to 256 hints and 65536 bytes for ten minutes in one session. A full window reports `overflow` and a loss. It cannot prevent a second alert on another device or after a restart.

[refetch](api.md#refetch) subscribes to the channel and watches its status. An event, a loss or a new `ready` number can request a refresh. So can a return from sleep. If messages that cannot be read keep arriving, the pause between their refreshes grows from half a second to 30 seconds. `when` filters events only. The first request sets a deadline. More events do not push it back. The same session, Query client and key share a batch. A prefix in that batch also covers exact requests for that key.

At most four invalidation calls run per Query client, one per key. One call can refresh several active queries. A change during a call can request one more batch. A refresh that joins a first fetch with no data can also need a follow-up, since that fetch may have started before the change. A call that times out after thirty seconds still holds its slot until it settles. Stopping the subscription cannot cancel work inside Query.

For [timed reads](recipes.md#timed-reads-with-a-query-cache), either Query schedules and retries a read or `poll` does. If `poll` runs the read, give the cache the result, not a second request. The timer counts from the reply. An age on the resulting value counts from its arrival, not from the cache write.

## Planned reconnects

Some servers accept a join and have no leave message. Use an owned connection for these rooms. A borrowed link ignores `rebuild()` and `expect()`. Supply `leave` or have the owner manage the remaining rooms. Once the hold after the last listener expires, the protocol asks to replace that connection. `rebuilding` marks the planned change. New joins wait and more releases can share the replacement during another `keepMs` window. The source opens again only if somebody still wants data. Planning the replacement adds no failure. A real failure while reconnecting still counts.

A planned break can miss data too. A retained channel still needs a fresh value. The [prices recipe](recipes.md#prices-in-rooms) shows the snapshot, the join order and what happens when the user switches rooms quickly.

## Retries and minimum waits

- A failed owned connection backs off: each failure doubles the retry window up to `retryMaxMs`. The actual delay is random in the upper half of that window. The defaults start at 125 to 250 ms and cap the window at 30000 ms. `retryAt` is the earliest next attempt while waiting.
- `now` asks for another attempt with changed credentials. `refresh` also tells the endpoint to refresh them. They share one chance to skip the local delay. Repeated failures back off. A stable connection restores that chance after `stableMs` (30000 ms), incoming traffic and active subscriptions for the wanted channels.
- SSE `retry:` sets a minimum after each failure, capped at five minutes. Zero clears it. For `sse` and `poll`, HTTP `Retry-After` sets a separate deadline up to 24 hours from the response. This cap applies to both seconds and HTTP dates, not to `nextMs` or a custom adapter's `attempt.retryAfter`. The latest applicable deadline wins. A credential change, pause or new subscription cannot shorten it.
- A failed channel has its own retry delay. Publishing a value resets that channel's failure count. If a join times out before its answer, an owned source can also plan a replacement to clear uncertain server state. A checked Socket.IO room instead waits with `joinFailure` and does not force a reconnect.
- A permanent refusal stops retries for that source or channel. The app decides which server replies mean refusal. A missing WebSocket close code or 1006 is always retried. SSE retries an ordinary end of stream. HTTP 204 ends it cleanly. An unsupported transport ends with a problem.

## Rejected messages

A decoder rejects a message when it throws or returns `undefined`. The client then reports one `decode` problem and counts one loss. A kept value becomes `stale`, because the rejected message could have changed it. The channel stays joined, so the next message is not missed. The next complete `latest` value makes the channel `current` again.

An `ordered` channel starts again, because the position of the rejected change is unknown. With `dense` and `linked` it asks for a new snapshot. A decoder that returns a promise stops its channel and retries, because it would fail for every message.

## Limits

The default [policy](api.md#policy) allows 4096 items, 262144 bytes and 5000 ms of age per queue. These are separate limits, and you can set just one of them. One large input can fail on its own. They do not bound total memory in the app, the network stack or code you supply.

- Early socket events count once per packet and charge the frame size once. Later, the values of one frame share its size, but text and binary values always count in full. A protocol must also limit the work it does when expanding one frame. WebSocket writes include bytes already queued when the socket reports them. Socket.IO adds the estimated sizes of the name and each argument unless you supply `bytes` for incoming frames.
- A polling answer can contain at most `limits.count` changes. Bound the response body in the request function before building that list. The push worker ignores payloads over 4096 bytes but still calls the notification policy.
- The SSE parser limits each event from its first byte, including line endings. That ends the connection if it is exceeded. The decoded text then counts twice its length in the queue of its channel, so with the default limits a single event can hold up to 131072 characters. Exceeding that retries only the channel. `maxLineBytes` and `maxIdBytes` can tighten the bounds. The default id limit is the smaller of 1024 bytes and the event limit.
- Ordinary channel delivery uses no queue. Nested input counts the item being processed too. A chain of sends has a work limit even if it leaves only one item waiting at a time. A long drain yields to the clock. With no size supplied, text costs three bytes per code unit, binary its byte length and other values 1024 bytes, with a minimum of one byte.
- Dense and linked channels share one budget between live input, pending changes and recovery replies. The request receives the remaining count and byte limits. A continuation token takes space too. The request can expire even when no changes are waiting. Set `limits` on the rule to override the channel budget.
- An overflow in delivery breaks coverage and retries the channel. Dense and linked channels then need a fresh snapshot. Overflow before ready or while reading the stream discards the attempt. The client reports `overflow`. A new subscription alone cannot recover lost events.
- `maxKeys` defaults to 4096 per source and counts each pair of event name and key. A watched key takes a slot even if only its status is watched. Looking up a handle alone does not. An ordered key with a remembered position keeps its slot after release. Exceeding the limit reports `overflow` and throws `RangeError`.

## Time

The session clock supplies wall time, timers and random samples. One timer in the source tracks the next connection, join, release or retry deadline. A heartbeat, partial stream event, early input or sampled reader can have its own timer. Moving a silence deadline on a busy link does not require replacing a timer for every message.

Credentials, connection and readiness share `connectTimeoutMs`. A join answer has `joinTimeoutMs`. Both default to 10000 ms. A plain WebSocket allows silence by default. Some [protocols](protocols.md) already send heartbeats. A probe after silence has `answerTimeoutMs` to get an answer, also 10000 ms by default. A heartbeat with `confirms` needs a specific reply. Other traffic alone cannot satisfy it.

A sleeping computer can wake after a deadline but before the timer runs. The source checks the clock again before delivery and on `resume()`. A backward jump of more than 1000 ms makes elapsed time uncertain. The source moves retry deadlines with the clock and fails an existing attempt rather than trusting it.

The default clock splits delays over 2147483647 ms across host timers so they cannot fire early at that limit. Timers can still run late. Configured durations stay whole milliseconds. Absolute deadlines can include a fraction of a millisecond; the default clock rounds up only when it sets a timer. See [a clock for local checks](recipes.md#a-clock-for-local-checks) for an elapsed clock and when not to use it.

## Returning to the app

Pass the optional [lifecycle](api.md#lifecycle) to `createClient` to follow the page or app. The lifecycle and the app can each pause it. Both must lift their pause before a source can start. A network return can shorten the current local retry delay, never a server deadline or a refusal.

[page](api.md#page) keeps hidden tabs connected by default. A freeze or `pagehide` pauses the session immediately. [native](api.md#native) waits for the first active state and pauses in the background by default. Both can delay a background pause with `pauseAfterMs`. The client checks that deadline before accepting late input, even if the timer never ran. A discarded page needs a new session.

With [`retryOnReturn`](recipes.md#retrying-after-a-network-return), a network wake gives an already failing owned source one chance to use its first retry window if the opening fails with a retry or timeout. The ordinary retry keeps its deadline and backoff, even through a credential refresh. If the extra opening is still pending, the ordinary retry or an eligible wake replaces it. Server waits still apply. That chance is limited to once per `retryMaxMs` and is not saved through a pause or a server wait. If the app paused offline, lift that pause before `wake`. A plain `live.resume()` does not waive a local wait.

## Ending a session

`pause()` closes owned connections and detaches from borrowed ones while keeping listeners. `resume()` checks the deadlines and demand again. `end()` marks the session dead before aborting its signal, clearing work, detaching the links and removing lifecycle listeners. Even a listener that ends the session in the middle of delivery stops the remaining calls. An ended client cannot start again.

An app still owns the work it started. Pass `channel.scope.signal` to a request for this login and check it after an `await` before writing to your cache. Clear private UI and cached values yourself. Use a new client, local inputs and push audience for the next login. Give each login a private cache or use login-specific keys and cancel the old requests.

## Observing delivery

The optional [trace hook](debugging.md) gets decisions from the client, not input from an adapter. It adds no subscription. `src/list.ts` assigns a number to each channel when it first appears in the trace. Only the client keeps the mapping back to keys. A failed hook stops tracing without stopping delivery.

`src/trace.ts` keeps the most recent decisions in a fixed number of slots. It checks age on writes and reads without a timer. The panel reads copies of the retained rows, not live status. The MCP server checks a fresh report for each question. Neither can publish into a channel.

[Recording and fault injection](recipes.md#repeating-a-failure) work at a different point. They wrap a source for one test session. Recording keeps only the inputs returned by the redactor. A delayed input still belongs to the original join. On the fake clock, ordinary timers run before playback at the same time. Faults draw from their own seed, not from the retry clock.

## The server side

The [hub and the event stream](server.md) are separate entry points. A client app does not load them.

`src/server.ts` keeps one set of joins for each socket. A join reserves its place before `authorize` runs, and an answer for a replaced join is ignored. The socket joins the channel at the moment its `joined` answer is written, so later publications reach it. The hub keeps no send queue. It asks the socket how much is queued and closes a socket that would pass the limit. `src/hub-work.ts` counts each permission check and history read until it really finishes, even after cancellation.

`src/hub-history.ts` keeps one position and one bounded log for each channel. A snapshot and its position are read together. A replay keeps the head of its first page. `src/server-sse.ts` keeps one position for the whole stream. It prepares a whole replay before sending any of it, and sends `expired` instead of a partial one. `src/stream-reader.ts` bounds what waits for each reader.

## What the tests show

The [model test](https://github.com/avhn/eventradio/blob/main/tests/model.test.ts) compares random sequences of listens, stops, sleeps, drops and late events with a smaller model. Other tests force a late join answer, a thrown listener, a user switch during a token request and an overflow during delivery. Framework tests cover server rendering, hydration, channel changes and cleanup. Loopback tests use real sockets and HTTP on the same machine.

The [account tests](https://github.com/avhn/eventradio/blob/main/tests/acceptance/accounts.test.ts) drop the account connection while trades, notices, push hints and a borrowed store keep working. Two listeners see 42 then 43 even when 43 arrives first. Other runs switch logins during a snapshot or restore a saved balance after history expires. The tests compare the same runs with and without tracing.

To exercise your own adapter, give [checkAdapter](api.md#checkadapter) a factory that returns a fresh [harness](api.md#harness) for each case. Use the supplied clock and limits, a numeric `sample` channel and a positive `keepMs`. A network adapter also needs a controllable peer. Count one credential read per owned attempt and none for a borrowed link. Even a public feed needs a test provider to pass the owned checks. Register each `name` and `run` with your runner. The cases check sharing, release, retries, late callbacks, refusal and overflow.

Those tests cannot prove that a server sends a complete snapshot, honors an id, never skips a change or closes a dead connection. They do not exercise a carrier network or a phone put to sleep by its operating system. Test your protocol's refusal codes, timeouts and recovery on the devices you support.
