# Server

Your server can publish to the same event map your client listens to. `createHub` serves the [channels](api.md#channels) protocol on a WebSocket server. `createStream` answers with a stream of server-sent events.

## A server and a client in one file

Save this as `live.ts` and run `bun live.ts`. It prints a new price every second.

```ts
import { createClient, keyed, latest } from "eventradio";
import { createHub, type HubConnection } from "eventradio/server";
import { channels, webSocket } from "eventradio/websocket";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new Error("market.quote: Send a price.");
  return raw;
}
const events = { quote: keyed(latest(price)) };

// Server
const hub = createHub<typeof events>({
  authorize: (_, event, key) => event === "quote" && key === "NOVA",
});
const server = Bun.serve<{ client?: HubConnection }>({
  hostname: "127.0.0.1",
  port: 3000,
  fetch(request, server) {
    if (!server.upgrade(request, { data: {} })) return new Response(null, { status: 400 });
  },
  websocket: {
    maxPayloadLength: 4096,
    open(socket) {
      socket.data.client = hub.open(socket, null);
    },
    message(socket, frame) {
      socket.data.client?.message(frame);
    },
    close(socket) {
      socket.data.client?.close();
    },
  },
});
setInterval(() => void hub.publish("quote", "NOVA", 40 + Math.random()), 1000);

// Client
const market = webSocket("ws://127.0.0.1:3000", events, { protocol: channels });
const live = createClient({ market });
live.events.market.quote("NOVA").on((n) => console.log("NOVA", n));
```

In an app, put `events` in a module that both sides import. TypeScript then checks the names, keys and payload types in `publish`. The hub does not run your decoder. Check input before publishing it.

Each socket needs its own handle. `hub.open(socket, user)` returns `{ message, close }`. Pass every incoming frame to `message`. Call `close` when the socket closes or fails.

Pass `{ protocol: channels }` to `webSocket`. The default client sends no join. The hub answers an accepted join with `joined`, not with a price. Without history, a publication before the join is lost to that reader. If you need to see the first update, subscribe and wait for the channel's `status` to say `active`, not just the connection to say `open`.

The hub answers a text `ping` with a text `pong`. If you send probes, use the [reader in the Bun recipe](recipes.md#a-hub-on-bun). It handles `pong` before passing JSON frames to `channels.read`. Otherwise the reply causes a `decode` problem and a reconnect.

### Sending a chat message

The hub socket accepts only joins, leaves and the text `ping`. Sending a chat message on it closes it with 4002. Use a separate command, for example `POST /rooms/lobby/messages`. Check the sender's permission to write, validate the text, save the message and then call `await hub.publish("line", "lobby", text)` for a keyed `line` event. The hub's `authorize` checks permission to read, not to write.

On the client, append each line in `live.events.chat.line("lobby").on(append)`. The channel value holds just the last line, not the conversation. Load missed messages after a break or use [numbered changes](#history-and-recovery).

## Where it runs

The hub needs a socket object with two methods. `send(text)` must take the text at once and return nothing, `true` or a positive number of bytes. It may return -1 for a queued message, as Bun does. `close(code)` must accept the application codes under [limits](#limits). Any other result of `send` closes the socket with 4008, and a thrown error closes it with 4011. A `bufferedAmount` property or a `getBufferedAmount()` method is optional.

The hub has run against real sockets on Bun, Deno and `ws` on Node.js. The Cloudflare recipe has run in Cloudflare's `workerd` runtime on a local machine, including a wake from hibernation, but not on Cloudflare's network. See the recipes for [Bun](recipes.md#a-hub-on-bun), [Node.js](recipes.md#a-hub-on-nodejs), [Deno](recipes.md#a-hub-on-deno) and [Cloudflare](recipes.md#a-hub-in-a-durable-object).

## Permission

The hub does not log anybody in. Check the login yourself before you call `open`, and pass the result as `user`. Never take the user from anything the client sends on the socket. For a private feed, check the origin before the upgrade too.

`authorize(user, event, key, signal)` runs on every join and on every history request that `respond` accepts. The event name and the key come from an untrusted client. Compare them with what this user may read.

```ts
import { keyed } from "eventradio";
import { createHub } from "eventradio/server";

const events = { inbox: keyed(Number) };
export const hub = createHub<typeof events, { id: string }>({
  authorize: (user, event, key) => event === "inbox" && key === user.id,
  pendingPerUser: { id: (user) => user.id, limit: 64 },
});
```

Return `false` only for a permanent refusal. The client then stops asking for that channel. If the check throws or returns something else, the hub closes the socket and the client tries again.

The hub does not repeat the check while a join lasts. When a user loses access, close their sockets.

## History and recovery

With `history` the hub numbers the changes of each channel and keeps a bounded number of them. A client with an [ordered](ordered.md) rule can then replay what it missed, or load a snapshot. The live frames and the replay items look like `{ "at": { "epoch": 3, "seq": 41 }, "data": 25 }`. You publish only the data.

Save this as `balance.ts` and run `bun balance.ts 1`. It prints a balance that grows by 25 every second. The argument is the epoch. Increase it on every restart because this demo loses its history.

```ts
import { createClient, keyed } from "eventradio";
import { ordered, type Recovery, type Replay, type Snapshot } from "eventradio/ordered";
import { createHub, type HubConnection } from "eventradio/server";
import { channels, webSocket } from "eventradio/websocket";

// Shared
function change(raw: unknown) {
  const { at, data } = raw as { at: { epoch: number; seq: number }; data: number };
  if (!Number.isSafeInteger(at?.seq) || typeof data !== "number")
    throw new Error("bank.delta: Send a position and an amount.");
  return { at, data };
}

async function read<T>(request: Recovery, replay: boolean): Promise<T> {
  const url = new URL("http://127.0.0.1:3002/history?event=delta");
  url.searchParams.set("key", request.key!);
  if (replay) url.searchParams.set("after", JSON.stringify(request.after));
  if (replay && request.next) {
    url.searchParams.set("head", JSON.stringify(request.head));
    url.searchParams.set("next", request.next);
  }
  const response = await fetch(url, { signal: request.signal });
  if (response.status === 403) return "refused" as T;
  if (!response.ok) throw new Error("bank.delta: The history request failed.");
  return (await response.json()) as T;
}

const events = {
  delta: keyed(
    ordered({
      mode: "dense",
      decode: change,
      position: (item) => item.at,
      snapshot: (request) => read<Snapshot<number>>(request, false),
      readSnapshot: (raw) => raw as Snapshot<number>,
      apply: (balance, item) => balance + item.data,
      replay: (request) => read<Replay>(request, true),
    }),
  ),
};

// Server
const hub = createHub<typeof events, string>({
  authorize: (account, event, key) => event === "delta" && key === account,
  pendingPerUser: { id: (account) => account, limit: 64 },
  history: {
    epoch: Number(Bun.argv[2]),
    initial: 0,
    reduce: (balance, amount) => Number(balance) + Number(amount),
  },
});

// Replace this with your login check.
const signedIn = (_: Request) => "NOVA";

Bun.serve<{ account: string; client?: HubConnection }>({
  hostname: "127.0.0.1",
  port: 3002,
  fetch(request, server) {
    const account = signedIn(request);
    if (new URL(request.url).pathname === "/history") return hub.respond(request, account);
    if (!server.upgrade(request, { data: { account } })) return new Response(null, { status: 400 });
  },
  websocket: {
    maxPayloadLength: 4096,
    open(socket) {
      socket.data.client = hub.open(socket, socket.data.account);
    },
    message(socket, frame) {
      socket.data.client?.message(frame);
    },
    close(socket) {
      socket.data.client?.close();
    },
  },
});
setInterval(() => void hub.publish("delta", "NOVA", 25), 1000);

// Client
const bank = webSocket("ws://127.0.0.1:3002", events, { protocol: channels });
const live = createClient({ bank });
const nova = live.events.bank.delta("NOVA");
nova.value.subscribe(() => console.log("Balance", nova.value.getSnapshot()?.state));
```

`respond` serves snapshots and replay over HTTP. Route a GET to it next to your socket, and give it the same user you give `open`. The event rule on the client makes both requests. `nova.value` holds the balance, and `nova.on` receives each change. Without `reduce` the snapshot is the last published value. Set `reduce` if each event is only a change.

In your app, put `events` in a module that both sides import. Check the whole response in `readSnapshot` and cap its size as you read it, as the [numbered trades](recipes.md#numbered-trades) recipe does.

When `respond` cannot serve a read, it answers with one of these statuses. The client in the example treats 403 as a refusal and tries again after the others.

| Status | Reason                                                                                   |
| -----: | ---------------------------------------------------------------------------------------- |
|    404 | The hub has no history.                                                                  |
|    400 | The request is not a GET, its query is malformed or its URL is longer than `frameBytes`. |
|    403 | `authorize` returned `false`.                                                            |
|    503 | The request was aborted, a work limit was reached, or a check or read failed.            |

The client compares epochs before sequence numbers. Every time you reset history, use an epoch strictly greater than all previous ones. Atomically increment a counter in durable storage before starting the new history. `Date.now()` alone is not enough: two resets in the same millisecond can reuse a position. A client can then mistake an old balance for the current one.

By default the memory store keeps 256 changes, 262144 bytes and five minutes per channel. It holds at most 1024 channels and never drops one, so publishing to another new channel fails. Raise `channels` in the settings if you have one channel for each user. A reader that asks for older changes gets `"expired"` and loads a snapshot. To keep history elsewhere, pass a [HubStore](api.md#hubstore) instead of the settings.

## Limits

| Option              | Default | When it is reached                               |
| ------------------- | ------: | ------------------------------------------------ |
| `maxClients`        |   65536 | The new socket is closed with 4008.              |
| `channels`          |      64 | The socket is closed with 4008.                  |
| `commandsPerSecond` |     256 | The socket is closed with 4008. Pings count too. |
| `frameBytes`        |    4096 | A command closes with 4002. A URL gets 400.      |
| `bytes`             |  262144 | A slow socket is closed with 4008.               |
| `pending`           |    4096 | A join closes with 4008. An HTTP read gets 503.  |
| `ageMs`             |   10000 | A join closes with 4000. An HTTP read gets 503.  |

The close codes are 4000 for a timeout, 4002 for invalid input, 4008 for overload and 4011 for a failed check or write. `publish` rejects a publication that cannot fit in `bytes` with a `RangeError` and closes no socket. Without history or `broadcast`, it checks this only while a socket has joined the channel.

`limits.pending` counts unfinished joins and history reads across the whole hub. By default one user can take every slot by opening enough sockets. Limit sockets per account before you accept an upgrade. Set `pendingPerUser` as in [Permission](#permission) to cap how many joins and reads one account can have in progress across all its sockets and HTTP requests.

Return the same nonempty string from `id` for that account on every connection and request. Use the authenticated account ID, not a socket ID or a key from the client. If `id` throws or returns an invalid ID, a join closes with 4011 and a read gets 503. Choose a positive `limit` below `limits.pending`. When that account reaches its limit, a new join closes with 4008 and a new read gets 503.

Stop `authorize` and `HubStore.read` when their signal aborts. Even after a socket closes, a request is cancelled or `ageMs` passes, the work counts against both limits until it finishes. Give the underlying database or service a timeout too.

The hub keeps no send queue of its own. It reads the queued bytes from the socket. If a socket cannot report them, only each single write is bounded.

A WebSocket client counts three bytes for each UTF-16 code unit. If your frames can be large, give the client three times the server's `bytes`, as the [Node.js recipe](recipes.md#a-hub-on-nodejs) does.

`heartbeatMs` is off by default. When you set it, a socket that sends nothing for that long is closed, even if it only listens. The client must send `ping` more often than that. The [Bun recipe](recipes.md#a-hub-on-bun) shows both sides.

## More than one process

Each process knows only its own sockets. Give the hub a `broadcast` function that sends each publication to the other processes, and pass what arrives to `receive`.

```ts
import { createHub } from "eventradio/server";

declare const bus: {
  send(frame: string): Promise<void>;
  listen(handle: (frame: string) => void): void;
};

export const hub = createHub<{ note: typeof String }>({
  authorize: (_, event, key) => event === "note" && key === undefined,
  broadcast: (frame) => bus.send(frame),
});
bus.listen(hub.receive);
```

`receive` is for trusted processes only. It delivers the frame without asking anybody, so never pass it input from a client. The bus must keep the order and must not return a frame to the process that sent it.

With history, all processes need one shared `HubStore`. The memory store would give each process its own numbers, and the hub refuses that combination.

`publish` commits to the store before it calls `broadcast`. If `broadcast` then fails, the change stays stored and the local sockets already have it. Do not publish it again, because it would get a new number. Retry inside `broadcast`, which holds the frame. If a process may have missed frames, close its client sockets so they join again and catch up.

The hub is not a message broker and not a database. It gives no delivery guarantee between processes by itself. Its history lives in memory unless you give it a store.

## Event streams

Use `createStream` when the client only listens. It returns a standard `Response`. Save this and run it to see a note every second.

```ts
import { createClient } from "eventradio";
import { createStream } from "eventradio/server/sse";
import { sse } from "eventradio/sse";

const events = { note: (raw: unknown) => String(JSON.parse(String(raw))) };
const stream = createStream<typeof events>();
Bun.serve({
  hostname: "127.0.0.1",
  port: 3001,
  idleTimeout: 30,
  fetch: (request) => stream.respond(request),
});

const notices = sse("http://127.0.0.1:3001", events);
const live = createClient({ notices });
live.events.notices.note.on(console.log);
setInterval(() => void stream.publish("note", "Ready"), 1000);
```

Call `respond` only after you check the login. A resume id proves nothing about who is asking. Use one stream for each audience. `respond(request, filter)` sends a reader only the events the filter approves.

The stream ends when the signal of its request aborts. A login can end sooner than the connection, so give the stream both signals:

```ts
import { createStream } from "eventradio/server/sse";

const inbox = createStream<{ note: string }>();

/** Abort `ended` when the user signs out or the login runs out. */
export function serve(request: Request, ended: AbortSignal) {
  if (request.method !== "GET") return inbox.respond(request);
  const signal = AbortSignal.any([request.signal, ended]);
  return inbox.respond(new Request(request, { signal }));
}
```

`respond` accepts GET and returns 405 for other methods. Pass those requests through without wrapping them: middleware may have already read the body. In Node.js, keep the original `Request` alive while you rely on its signal. The stream retains the request you pass to `respond`. If you wrap another request as above, keep that original in your HTTP handler too.

The filter works only in `respond`. `replay` returns every event in its range, and `snapshot` returns whatever your callback returns. Never serve either one to a reader who may see only part of the stream. Give each audience its own stream instead, and check that audience on the recovery route too.

```ts
import { createStream } from "eventradio/server/sse";

// Increment the stream's durable counter and return its new value.
declare function reserveEpoch(): Promise<number>;
declare function isStaff(request: Request): Promise<boolean>;

export const staff = createStream<{ note: string }>({ history: { epoch: await reserveEpoch() } });

export async function replay(request: Request) {
  if (!(await isStaff(request))) return new Response(null, { status: 403 });
  const query = new URL(request.url).searchParams;
  const after = { epoch: Number(query.get("epoch")), seq: Number(query.get("seq")) };
  return Response.json(staff.replay(after));
}
```

The stream sends a comment after 15 seconds of quiet. Set your HTTP server's idle timeout above that. `Bun.serve` closes a quiet request after 10 seconds unless you raise `idleTimeout`.

With `history: { epoch, count }` each event arrives as `{ at, event, data }` and a reader continues from `Last-Event-ID`. The epoch rule from [history and recovery](#history-and-recovery) applies here too. When the history no longer reaches back, the reader gets an `expired` event and continues from the latest position. Add `expired: String` to the client's events and load your state again when it arrives. Without history, a reader that missed something gets `expired` as well.

A new reader sends no `Last-Event-ID`. It starts at the latest position and gets no earlier events.

The `history` settings say how much is kept. The `limits` of the stream say how much one reader can be sent at once: 256 events and 262144 bytes by default. A reader that needs more than that gets `expired`, never part of the replay, even when the history still holds everything.

A stream has one position for all its events. The hub has one per channel. A filtered stream therefore has gaps in its numbers. For a `dense` ordered rule, use an unfiltered stream with one kind of event. Serve its snapshot from `stream.snapshot(read)` and its history from `stream.replay(after)`.

With more than one process, pass a shared [StreamStore](api.md#streamstore) as `history`. Its methods and `notify` must be synchronous. They return values, never promises. Set `notify` to tell the other processes about a commit, and call `refresh` when they hear it. Call `refresh` again after the link between processes was down. If `publish` throws after the commit, the message says whether to call `refresh` or retry the notification. Delivery and notification can both fail. The error is then an `AggregateError`, and you call `refresh` and retry the notification. Do not publish the event again.

Streams have run on Bun, on `node:http` and in Cloudflare's `workerd` runtime on a local machine. See the [Node.js recipe](recipes.md#an-event-stream-on-nodejs). Other runtimes that serve a standard `Response` have not been tried.

On Cloudflare, keep the stream in a Durable Object and add `enable_request_signal` to `compatibility_flags`. Without that flag the runtime does not tell the stream that a reader has left. The reader then counts against `maxClients` for longer and keeps the object awake.
