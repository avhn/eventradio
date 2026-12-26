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
2. An [adapter](api.md#adapter) makes a link for this attempt. The source installs cleanup before calling `start`. For WebSocket and server-sent events the endpoint function runs again on every attempt. Its signal belongs to that attempt.
3. The adapter calls `attempt.ready(join)` when the connection can take subscriptions. The source increments `ready` and asks for the channels that still have listeners. Each request gets a new id and a [sink](api.md#sink), the callbacks for that join alone.
4. `sink.joined()` makes the channel active. `sink.receive` passes input to the channel. A late callback for an old join cannot write through a new one. Keep the original sink in the callback.
5. The last listener to leave stops delivery. On a connected source the subscription normally stays for `keepMs` (100 ms). A quick remount can take it back. A message skipped during the wait breaks coverage. After release the value is cleared. With no channels left the source can close.

An owned link lets eventradio reconnect and check its health. A borrowed link attaches to a client the app controls. On `down()` the source can wait in `offline` for that client to come back. Its adapter must detach its callbacks without closing the borrowed client. Do not put a second retry loop around an owned source.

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

A plain decoder publishes an event and its value with `unknown` freshness. It cannot say whether a previous change is missing. `latest(decode)` says each event replaces the whole value. An optional second function can mark a decoded value `stale` by returning false. It still reaches listeners. Throw in the decoder to reject invalid input instead.

A channel's `ready` records the connection number of its last successful join. A rejoin on the same connection can keep that number. Watch `losses` too if every break matters. On a break the last value may stay visible, so read freshness before displaying it. On refusal the affected value is cleared. Neither a new join nor an SSE id proves that a gap was filled.

## Delivery

`src/protocol.ts` reads a socket frame once and routes packets by event and key. A protocol can ask for a first snapshot with `hello` and hold packets until `ready`. A login frame goes first and makes waiting for ready the default. Early input belongs only to that attempt. It drains in order before pending join writes. With confirmations enabled, data for an unconfirmed join is a loss. Answer by id when an old and a new request can have the same name.

`src/parser.ts` reads one HTTP response as bytes. It keeps partial lines across chunks, joins `data` lines with a newline and dispatches at a blank line. A block without a name uses `message`. The resume id belongs to the whole stream, even when nobody wants the event that set it. A new login starts without the old id.

`src/dispatch.ts` checks the input once per delivery, before calling listeners. The decoder must finish synchronously. Undefined is reserved for an empty value. A thrown error, an undefined result or a promise breaks coverage. The channel reports `decode` and retries the subscription. If the frame itself cannot be read, the source retries the connection instead.

The channel publishes value and status before calling event handlers. Store subscribers then read the latest snapshot. Equal values by `Object.is` need no value notification. Event handlers still get equal events. `getSnapshot()` returns the same object until a change and never checks a clock. Treat snapshots and events as immutable.

`src/list.ts` walks registrations in place. Removing one takes effect immediately. A listener added during that walk waits for the next publication. A throw or a rejected promise goes to the listener's `onError`, the client's `onError` or the console. A failed call is never retried. The dispatcher does not wait for a listener's promise. If a handler sends another event on the same channel, the new input waits behind this delivery.

## Planned reconnects

Some servers accept a join and have no leave message. Once the hold after the last listener expires, the protocol asks to replace that connection. `rebuilding` marks the planned change. New joins wait and more releases can share the replacement during another `keepMs` window. The source opens again only if somebody still wants data. Planning the replacement adds no failure. A real failure while reconnecting still counts.

A planned break can miss data too. A retained channel still needs a fresh value. The [prices recipe](recipes.md#prices-in-rooms) shows the snapshot, the join order and what happens when the user switches rooms quickly.

## Retries and minimum waits

- A failed owned connection backs off: each failure doubles the retry window up to `retryMaxMs`. The actual delay is random in the upper half of that window. The defaults start at 125 to 250 ms and cap the window at 30000 ms. `retryAt` is the earliest next attempt while waiting.
- `now` asks for another attempt with changed credentials. `refresh` also tells the endpoint to refresh them. They share one chance to skip the local delay. Repeated failures back off. A stable connection restores that chance after `stableMs` (30000 ms), incoming traffic and active subscriptions for the wanted channels.
- A server can set a floor, the shortest wait it will accept. SSE `retry:` sets a minimum after each failure, capped at 300000 ms. Zero clears it. HTTP `Retry-After` sets a separate deadline from the response. The latest applicable deadline wins, even for a credential change. Removing and adding a listener cannot shorten it.
- A failed channel has its own retry delay. Publishing a value resets that channel's failure count. If a join times out before its answer, an owned source can also plan a replacement to clear uncertain server state.
- A permanent refusal stops retries for that source or channel. The app decides which server replies mean refusal. A missing WebSocket close code or 1006 is always retried. SSE retries an ordinary end of stream. HTTP 204 ends it cleanly. An unsupported transport ends with a problem.

## Limits

The default [policy](api.md#policy) allows 256 items, 262144 bytes and 5000 ms of age per queue. These are separate limits. One large input can fail on its own. They do not bound total memory in the app, the network stack or code you supply.

- Early WebSocket events count once per packet and charge the frame size once. A protocol must also limit the work it does when expanding one frame. Outgoing writes include bytes already queued when the socket reports them.
- The SSE parser limits each event from its first byte, including line endings. That ends the connection if it is exceeded. The decoded text then counts twice its length in the queue of its channel, so with the default limits a single event can hold up to 131072 characters. Exceeding that retries only the channel. `maxLineBytes` and `maxIdBytes` can tighten the bounds. The default id limit is the smaller of 1024 bytes and the event limit.
- Ordinary channel delivery uses no queue. Nested input counts the item being processed too. A chain of sends has a work limit even if it leaves only one item waiting at a time. A long drain yields to the clock. With no size supplied, text costs three bytes per code unit, binary its byte length and other values 1024 bytes, with a minimum of one byte.
- An overflow in delivery breaks coverage and retries the channel. Overflow before ready or while reading the stream discards the attempt. The client reports `overflow`. A new subscription cannot recover lost events on its own.
- `maxKeys` defaults to 4096 per source and counts each pair of event name and key. A watched key takes a slot even if only its status is watched. Looking up a handle alone does not. Exceeding the limit reports `overflow` and throws `RangeError`. Stop unused watchers too.

## Time

The session clock supplies wall time, timers and random samples. One timer in the source tracks the next connection, join, release or retry deadline. A heartbeat, partial stream event, early input or sampled reader can have its own timer. Moving a silence deadline on a busy link does not require replacing a timer for every message.

Credentials, connection and readiness share `connectTimeoutMs`. A join answer has `joinTimeoutMs`. Both default to 10000 ms. A quiet connection stays open unless you ask for a silence check or a heartbeat. A probe after silence has `answerTimeoutMs` to get an answer, also 10000 ms by default. A heartbeat with `confirms` needs a specific reply. Other traffic alone cannot satisfy it.

A sleeping computer can wake after a deadline but before the timer runs. The source checks the clock again before delivery and on `resume()`. A backward jump of more than 1000 ms makes elapsed time uncertain. The source moves retry deadlines with the clock and fails an existing attempt rather than trusting it.

## Ending a session

`pause()` disconnects while keeping listeners. `resume()` checks the deadlines and demand again. `end()` marks the session dead before aborting its signal, clearing work and detaching the links. Even a listener that ends the session in the middle of delivery stops the remaining calls. An ended client cannot start again.

An app still owns the work it started. Pass `channel.scope.signal` to a request for this login and check it after an `await` before writing to your cache. Clear private UI and cached values yourself. Create a new client and new local producers for the next login.

## What the tests show

The [model test](https://github.com/avhn/eventradio/blob/main/tests/model.test.ts) compares random sequences of listens, stops, sleeps, drops and late events with a smaller model. Other tests force a late join answer, a thrown listener, a user switch during a token request and an overflow during delivery. React tests cover server rendering, remounts and updates during a render. Loopback tests use real sockets and HTTP on the same machine.

Those tests cannot prove that a server sends a complete snapshot, honors an id, never skips a change or closes a dead connection. They do not exercise a carrier network or a phone put to sleep by its operating system. Test your protocol's refusal codes, timeouts and recovery on the devices you support.
