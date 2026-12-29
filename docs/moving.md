# Moving an app that already has a socket

Move one piece at a time. Keep your screen, your payload checks and your commands, and change who reads the connection.

Each guide has two steps. In **step one** the old connection stays and eventradio only receives its messages. You can stop there. In **step two** eventradio owns the connection.

| You use today                                 | Guide                                                  |
| --------------------------------------------- | ------------------------------------------------------ |
| `socket.io-client`                            | [Borrow a Socket.IO socket](#borrow-a-socketio-socket) |
| `reconnecting-websocket` or `partysocket`     | [Keep a WebSocket client](#keep-a-websocket-client)    |
| The browser's `EventSource`                   | [Keep an EventSource](#keep-an-eventsource)            |
| `@microsoft/fetch-event-source`               | [Keep fetch-event-source](#keep-fetch-event-source)    |
| A wrapper around `WebSocket` written in house | [Keep your own wrapper](#keep-your-own-wrapper)        |

## What was tested

Every guide is a set of programs in [examples/moving](https://github.com/avhn/eventradio/blob/main/examples/moving/moving.test.ts): before, step one and step two. Each release compiles all of them against the packed package and runs them against one [local server](https://github.com/avhn/eventradio/blob/main/examples/moving/server.ts) that plays one [recorded session](https://github.com/avhn/eventradio/blob/main/examples/moving/shared/transcript.ts). The server drops the connection halfway and sends one broken message. Each program must show these lines, once each and in this order: `unread 3`, `mail Ada: Lunch`, `rejected unread`, `mail Bo: Invoice`, `unread 5`, `mail Cy: Ticket`.

The WebSocket and Socket.IO programs also give a command before the connection is open and one after the session. Both must reach the server once. The stream programs must send `Last-Event-ID` when they return.

The programs check this and no more. The tables below say what differs. To run the programs yourself, use `bun install`, `bun check` and `bun test` in `examples/moving`. `bun browser.ts` checks EventSource and fetch-event-source in Google Chrome.

## A broken message

A decoder that throws or returns `undefined` skips only that message: `onError` gets one `decode` problem with the event name. The last value stays, marked `stale`, and the next message arrives as usual. The programs pass `onError: showProblem(show)` from [inbox.ts](https://github.com/avhn/eventradio/blob/main/examples/moving/shared/inbox.ts) to `createClient` to show these rejections.

## What is the same everywhere in step two

- Nothing opens until the first listener subscribes, and the connection closes shortly after the last one leaves. Watching only the status opens nothing.
- Temporary failures retry with a doubling delay and jitter: 125 to 250 ms first, at most 30 seconds before server minimums. `retryMinMs` and `retryMaxMs` change that. A stable connection with incoming traffic and active subscriptions [resets the delay](architecture.md#retries-and-minimum-waits). A permanent refusal or a clean end stops retries.
- A connection attempt may take 10 seconds (`connectTimeoutMs`).
- `live.status.inbox` replaces your open, close and error handlers. Each channel's `status` says whether its value is current. A new connection alone never makes an old value current.
- `live.end()` replaces `close()`. Make a new client for the next login.

Step one has a smaller change: a [local input](api.md#local) sees payloads, not the connection. Keep your old connection indicator and reload logic until step two.

## Borrow a Socket.IO socket

Programs: [before](https://github.com/avhn/eventradio/blob/main/examples/moving/socket-io/before.ts), [step one](https://github.com/avhn/eventradio/blob/main/examples/moving/socket-io/step.ts), [step two](https://github.com/avhn/eventradio/blob/main/examples/moving/socket-io/after.ts). Tested with `socket.io-client` and `socket.io` 4.8.4.

Before:

```ts
socket.on("unread", (raw: unknown) => {
  try {
    show(unreadLine(count(raw)));
  } catch {
    show("rejected unread");
  }
});
```

Step one. Pass the socket itself. eventradio listens on it and owns nothing:

```ts
const inbox = socketIO(socket, { unread: latest(count), mail });
const live = createClient({ inbox }, { onError: showProblem(show) });
live.events.inbox.unread.on(showUnread(show));
live.events.inbox.mail.on(showMail(show));
```

Keep sending with `socket.emit` and `emitWithAck`. If the server asks for an acknowledgement, keep your own listener for the answer: eventradio reads the event and never calls the callback. `live.end()` removes eventradio's listeners and leaves the socket open, so your app still closes it on logout.

Step two. Pass a factory. It returns a new socket with its own Manager for each attempt:

```ts
const inbox = socketIO(
  () => {
    socket = io(url, { transports: ["websocket"], forceNew: true, autoConnect: false });
    return socket;
  },
  { unread: latest(count), mail },
);
```

A command emitted on a socket that never connects is lost with that socket. Hold commands until a socket connects, as the [step two program](https://github.com/avhn/eventradio/blob/main/examples/moving/socket-io/after.ts) does. When the app stops, reject the commands it still holds, or their promises never settle. The factory may be async: read a fresh token there.

| What                         | socket.io-client      | Step one                             | Step two                                |
| ---------------------------- | --------------------- | ------------------------------------ | --------------------------------------- |
| Who reconnects               | The Manager           | The Manager                          | eventradio, with a new socket each time |
| Delay between attempts       | 1 to 5 s              | 1 to 5 s                             | 125 ms to 30 s                          |
| Server calls `disconnect()`  | Stays disconnected    | Stays disconnected, see `needsOwner` | Connects again                          |
| Commands while offline       | Buffered              | Buffered                             | Hold them yourself                      |
| Acknowledging a server event | Your callback         | Your callback                        | Your listener on each socket            |
| Closing                      | `socket.disconnect()` | `live.end()`, then disconnect        | `live.end()`                            |

To hear that a borrowed socket needs attention, use [needsOwner](api.md#socketiooptions). If your events carry more than one argument or a room key, [describe the protocol](api.md#socketprotocol).

You can [check a heartbeat reply](recipes.md#checking-a-heartbeat-reply) without changing who owns the socket. The owner still decides when to reconnect, so `retryOnReturn` does not change its policy. If you want eventradio to [confirm joins and leaves](recipes.md#confirming-a-room-with-a-callback), pass a factory for fresh sockets instead. The same source must own the socket and manage the room from join through cleanup, so do not wrap it in `tabs` or host it in a worker.

## Keep a WebSocket client

Programs: [before](https://github.com/avhn/eventradio/blob/main/examples/moving/reconnecting-websocket/before.ts), [before on partysocket](https://github.com/avhn/eventradio/blob/main/examples/moving/reconnecting-websocket/before-partysocket.ts), [step one](https://github.com/avhn/eventradio/blob/main/examples/moving/reconnecting-websocket/step.ts), [step two](https://github.com/avhn/eventradio/blob/main/examples/moving/reconnecting-websocket/after.ts). For the `PartySocket` class with a room: [before](https://github.com/avhn/eventradio/blob/main/examples/moving/reconnecting-websocket/party-before.ts), [step one](https://github.com/avhn/eventradio/blob/main/examples/moving/reconnecting-websocket/party-step.ts), [step two](https://github.com/avhn/eventradio/blob/main/examples/moving/reconnecting-websocket/party-after.ts). Tested with `reconnecting-websocket` 4.4.0 and `partysocket` 1.3.0.

Before:

```ts
socket.addEventListener("message", ({ data }) => {
  const { event, data: raw } = JSON.parse(String(data)) as { event: string; data: unknown };
  try {
    if (event === "unread") show(unreadLine(count(raw)));
    if (event === "mail") show(mailLine(mail(raw)));
  } catch {
    show(`rejected ${event}`);
  }
});
```

Step one. Keep the socket and hand each payload to a local input. `webSocket` always owns the socket it opens, so do not return your old one from `make`:

```ts
const input = local({ unread: latest(count), mail });
const live = createClient({ inbox: input.source }, { onError: showProblem(show) });

socket.addEventListener("message", ({ data }) => {
  const { event, data: raw } = JSON.parse(String(data)) as { event: string; data: unknown };
  if (event === "unread" || event === "mail") input.raw(event, raw);
});
```

Step two. Without a protocol, `webSocket` reads JSON frames of the form `{"event":"unread","key":"optional","data":3}`. A frame with `data` and no `event` can name its event in `type`. If it has both, `type` is ignored:

```ts
const inbox = webSocket(url, { unread: latest(count), mail });
```

This reader checks every frame, also those for events that nothing listens to. A frame without `data`, such as `{"event":"notice"}`, counts as broken and the connection is retried. So does a `ready` control frame that has `data` and no `event`. Your old handler probably passed over such frames. If your server sends them, skip them with a [protocol](https://github.com/avhn/eventradio/blob/main/examples/moving/reconnecting-websocket/notices.ts):

```ts
const notices: Protocol<string | ArrayBuffer> = {
  read: (frame) => {
    const { event, data } = JSON.parse(frame as string) as { event: string; data?: unknown };
    return data === undefined ? undefined : { event, data };
  },
};

const inbox = webSocket(url, { unread: latest(count) }, { protocol: notices });
```

For any other format, [describe the protocol](recipes.md#your-own-protocol) too.

### A PartySocket room

`PartySocket` builds the address for you: `/parties/main/<room>`, then `_pk`, an ID that stays the same across reconnects, then your `query`. In step one it keeps doing that. In step two you write the same address in the endpoint function, which runs before each attempt:

```ts
const id = crypto.randomUUID();
const inbox = webSocket(
  () => {
    const query = new URLSearchParams({ _pk: id, token: token() });
    return { url: `wss://${host}/parties/main/inbox?${query}` };
  },
  { unread: latest(count), mail },
);
```

This is the address for `host`, `room` and `query`. If you set `party`, `path`, `prefix` or `basePath`, log `socket.url` in the old app and copy what it shows.

eventradio has no `send`. If the app sends commands, keep a handle on each socket with `make` and hold commands while it is closed, with a limit, as the [step two program](https://github.com/avhn/eventradio/blob/main/examples/moving/reconnecting-websocket/after.ts) does.

| What                    | reconnecting-websocket, partysocket   | Step two                                           |
| ----------------------- | ------------------------------------- | -------------------------------------------------- |
| First retry             | 1 to 5 s at random (partysocket: 3 s) | 125 to 250 ms                                      |
| Later retries           | Grow by 1.3, at most 10 s             | Double, at most 30 s                               |
| Time allowed to connect | 4 s                                   | 10 s                                               |
| Delay resets after      | 5 s open                              | 30 s working                                       |
| `send` while closed     | Queued without a limit                | Your queue                                         |
| Close codes             | All reconnect                         | All reconnect unless `close` says refused          |
| Opens                   | When constructed                      | On the first listener                              |
| Credentials per attempt | A URL function                        | An endpoint function, with a login frame           |
| Silent connection       | Not detected                          | `silenceMs` reconnects. Add `ping` to probe first. |

The reply to `ping` must pass `protocol.read`. For a plain text `pong`, see the [hub reader](recipes.md#a-hub-on-bun). See also [SocketOptions](api.md#socketoptions) and [a token that expires](recipes.md#a-token-that-expires).

## Keep an EventSource

Programs: [before](https://github.com/avhn/eventradio/blob/main/examples/moving/eventsource/before.ts), [step one](https://github.com/avhn/eventradio/blob/main/examples/moving/eventsource/step.ts), [step two](https://github.com/avhn/eventradio/blob/main/examples/moving/eventsource/after.ts). Tested with the `EventSource` of Google Chrome 159 and, under Bun, with the `eventsource` package 4.1.0.

Step one hands the text of each event to a local input:

```ts
for (const name of ["unread", "mail"] as const)
  source.addEventListener(name, (message) =>
    input.raw(name, (message as MessageEvent<string>).data),
  );
```

Step two. Decoders receive the text of the event, not parsed JSON. Events without a name go to `message`:

```ts
const json =
  <T>(decode: (raw: unknown) => T) =>
  (raw: unknown): T =>
    decode(JSON.parse(String(raw)));

const inbox = sse("/events", {
  unread: latest(json(count)),
  mail: json(mail),
});
```

| What                           | EventSource                    | Step two                                          |
| ------------------------------ | ------------------------------ | ------------------------------------------------- |
| Address                        | Relative or absolute           | The same. Without a page, absolute only           |
| Request headers                | None of your own               | An endpoint function returns them on each attempt |
| Cookies                        | `withCredentials`              | `credentials: "include"` in the returned plan     |
| HTTP error, wrong content type | Closes for good                | Retries, unless `classify` says refused           |
| HTTP 204                       | Closes for good                | Stops                                             |
| `retry:` from the server       | The delay                      | The shortest delay, capped at 5 minutes           |
| `lastEventId` on each message  | Available                      | Not passed to decoders: put the id in the data    |
| `Last-Event-ID` on reconnect   | Sent                           | Sent. Heartbeats and `retry:` lines keep the ID   |
| Runs where there is no DOM     | Needs a polyfill on many hosts | Needs a `fetch` that streams                      |

If you add request headers, check the [stream redirect rules](recipes.md#server-sent-events).

On React Native, pass the `fetch` of `expo/fetch`. See [StreamOptions](api.md#streamoptions).

## Keep fetch-event-source

Programs: [before](https://github.com/avhn/eventradio/blob/main/examples/moving/fetch-event-source/before.ts), [step one](https://github.com/avhn/eventradio/blob/main/examples/moving/fetch-event-source/step.ts), [step two](https://github.com/avhn/eventradio/blob/main/examples/moving/fetch-event-source/after.ts). Tested with `@microsoft/fetch-event-source` 2.0.1 under Bun and in Google Chrome 159.

Step one is the same as for EventSource: call `input.raw(event, data)` in `onmessage`.

Step two. Headers go in the endpoint function. A `fetch` of your own keeps the method and the body:

```ts
const inbox = sse(
  () => ({
    url,
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
  }),
  {
    unread: latest(json(count)),
    mail: json(mail),
  },
  {
    fetch: (address, init) =>
      fetch(address, { ...init, method: "POST", body: JSON.stringify({ folder: "inbox" }) }),
  },
);
```

### One request with one answer

**A POST can run twice.** When a 200 response stream ends, eventradio treats it as a lost connection and sends the request again. fetch-event-source without an `onclose` stops there.

A 307 or 308 redirect can also send the POST again, before any error handler runs. Use the final URL and set `redirect: "error"` in the fetch-event-source options or in the plan you give `sse`. For a command that must not take effect twice, send an operation id and have the server ignore repeats of that id.

In fetch-event-source, throw from `onerror` to stop retries. Also set `openWhenHidden: true`. Otherwise hiding the page aborts the request and showing it can send it again without calling `onerror`.

In step two, use a separate client so ending it does not stop other sources. End it at the last event and at the first problem. HTTP 204 ends a stream without reporting a problem, so watch the status as well:

```ts
import { createClient } from "eventradio";
import { sse } from "eventradio/sse";

function ask(url: string, question: string): Promise<string> {
  return new Promise((resolve, reject) => {
    let text = "";
    const reply = sse(
      () => ({ url, redirect: "error" }),
      { word: String, done: String },
      {
        fetch: (address, init) => fetch(address, { ...init, method: "POST", body: question }),
      },
    );
    const live = createClient(
      { reply },
      {
        onError: (problem) => {
          live.end();
          reject(new Error(problem.message, { cause: problem.cause }));
        },
      },
    );
    live.events.reply.word.on((word) => {
      text += word;
    });
    live.events.reply.done.on(() => {
      resolve(text);
      live.end();
    });
    live.status.reply.subscribe(() => {
      if (live.status.reply.getSnapshot().phase === "ended")
        reject(new Error("The server ended the stream without an answer."));
    });
  });
}
```

The tests run [once-before.ts](https://github.com/avhn/eventradio/blob/main/examples/moving/fetch-event-source/once-before.ts) and [once-after.ts](https://github.com/avhn/eventradio/blob/main/examples/moving/fetch-event-source/once-after.ts). They count requests for a complete answer, a cut one and a page hidden while waiting. They also check that HTTP 204 fails and that 307 and 308 redirects cannot repeat the POST.

| What                   | fetch-event-source                  | Step two                                                  |
| ---------------------- | ----------------------------------- | --------------------------------------------------------- |
| End of stream          | Done, unless `onclose` throws       | Asks again                                                |
| Delay between attempts | 1 s, or `retry:`                    | 125 ms to 30 s before server minimums                     |
| Stop retrying          | Throw from `onerror`                | `classify`, or return `"refused"` from the endpoint       |
| Check the response     | `onopen`                            | Status 200 and the content type are required              |
| Hidden page            | Closes, and asks again when visible | Stays open unless you add a [page lifecycle](api.md#page) |
| Method and body        | Options                             | Your `fetch`                                              |
| Stop                   | `AbortController`                   | `live.end()`, or remove the last listener                 |

The client caps `retry:` at five minutes and `Retry-After` at 24 hours. A custom `fetch` must pass through `init.redirect`, as the spread above does.

A page lifecycle pauses every source of the client, not only this one.

## Keep your own wrapper

Programs: [the wrapper](https://github.com/avhn/eventradio/blob/main/examples/moving/home-made/wrapper.ts), [before](https://github.com/avhn/eventradio/blob/main/examples/moving/home-made/before.ts), [step one](https://github.com/avhn/eventradio/blob/main/examples/moving/home-made/step.ts), [step two](https://github.com/avhn/eventradio/blob/main/examples/moving/home-made/after.ts). The wrapper logs in with a first frame, subscribes by topic, retries after 250 ms and pings every 30 seconds.

Step one. Its handlers feed a local input:

```ts
socket.subscribe("unread", (body) => input.raw("unread", body));
socket.subscribe("mail", (body) => input.raw("mail", body));
```

Step two. Write the server's messages down once, as a protocol. Then delete the wrapper:

```ts
const protocol: Protocol<string | ArrayBuffer> = {
  read: (frame) => {
    const message = JSON.parse(frame as string) as { op: string; topic: string; body: unknown };
    if (message.op === "ready" || message.op === "pong") return { type: message.op };
    if (message.op === "msg") return { event: message.topic, data: message.body };
    return undefined;
  },
  join: ({ event }) => JSON.stringify({ op: "sub", topic: event }),
  leave: ({ event }) => JSON.stringify({ op: "unsub", topic: event }),
  heartbeat: {
    everyMs: 30_000,
    frame: () => JSON.stringify({ op: "ping" }),
    confirms: true,
  },
};

const inbox = webSocket(
  () => ({ url, login: JSON.stringify({ op: "auth", token }) }),
  { unread: latest(count), mail },
  { protocol },
);
```

With a login frame, subscriptions wait for a `ready` packet. Commands stay yours: the program holds them until the connection phase is `open`. The phase changes just before the topics are joined, so it sends them one microtask later. They then follow the subscriptions, as they did in the wrapper.

| What                   | The wrapper here              | Step two                              |
| ---------------------- | ----------------------------- | ------------------------------------- |
| Retry delay            | 250 ms, always                | 125 ms to 30 s                        |
| Unanswered ping        | Ignored                       | Reconnects after 10 s                 |
| Unsubscribe            | Not supported                 | Sends `leave` after the last listener |
| Two handlers per topic | The second replaces the first | Both receive                          |
| Commands before login  | Queued                        | Your queue                            |

Your wrapper differs from this one. Compare it point by point, and add a line to your own table for each thing it does that is not listed here.

## Move the menu

A second reader needs no second connection. `unread.on(show)` sees only future events. A menu that opens later can read the value at once:

```ts
import type { Channel } from "eventradio";

export function watchMenu(unread: Channel<number>, show: (n: number) => void) {
  function render() {
    const n = unread.value.getSnapshot();
    if (n !== undefined) show(n);
  }
  const stop = unread.value.subscribe(render);
  render();
  return stop;
}
```

Call the returned function when the menu closes. In React, [useValue](api.md#usevalue) does the reading and cleanup. Keep the initial value you already load: adding a listener cannot bring back a message sent before it attached.

## Check a disconnect

After step two, replace the old connection indicator with a check on the value itself:

```ts
import type { Channel } from "eventradio";

export function watchFreshness<T>(channel: Channel<T>, markOutdated: (outdated: boolean) => void) {
  function render() {
    markOutdated(channel.status.getSnapshot().freshness !== "current");
  }
  const stop = channel.status.subscribe(render);
  render();
  return stop;
}
```

Watching status alone opens nothing, so keep the value or event listeners. Disconnect while the screen is visible. The value should stay marked until a complete one arrives. With a plain decoder, a break marks a kept value `stale`, and the next event returns it to `unknown`, not `current`. If the server sends only changes, fetch the value again after a return, or [number the changes](ordered.md).
