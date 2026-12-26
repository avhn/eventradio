# Moving an app that already has a socket

Start with one event on one source. Here the inbox and the menu both show an unread count. Each message gives the whole count, not an instruction to add one. Keep your outgoing commands and login code.

Install `eventradio`. Pick the first step for [Socket.IO](#borrow-a-socketio-socket) or [WebSocket](#keep-a-websocket-client). Both give the rest of the app the same `unread` channel. Keep the initial count you already load. Adding a listener cannot bring back a message sent before it attached.

## Borrow a Socket.IO socket

The rest of the app keeps using the socket as before, including commands with acknowledgements. If the server asks the client to acknowledge an event, keep your own listener for the answer. eventradio reads the event but never answers it.

Replace the badge listener, not the socket. The server emits `unread` with a number as its first argument. Call `startMail(socket, showBadge)` once per login instead of `oldBadge(socket, showBadge)`. If the old listener is already running, call its stop function first.

```ts
import { createClient, latest } from "eventradio";
import { socketIO } from "eventradio/socket-io";
import type { Socket } from "socket.io-client";

function count(raw: unknown) {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
    throw new Error("mail.unread: Send a nonnegative integer.");
  return raw;
}

type Show = (n: number) => void;

// Before: the badge owns a socket listener.
export function oldBadge(socket: Socket, show: Show) {
  const receive = (raw: unknown) => show(count(raw));
  socket.on("unread", receive);
  return () => socket.off("unread", receive);
}

// After: the app owns the client. The badge owns one subscription.
export function startMail(socket: Socket, show: Show) {
  const mail = socketIO(socket, { unread: latest(count) });
  const live = createClient({ mail });
  const unread = live.events.mail.unread;
  const stopBadge = unread.on(show);
  return { live, unread, stopBadge };
}
```

The menu can keep its old listener. The socket still connects, sends and retries as before. `stopBadge()` removes only the badge. `live.end()` detaches eventradio without closing the socket or changing its Manager. The app must still close the old socket on logout. Use a separate socket for the next login.

Keep the socket object as the first argument. Wrapping it in `() => socket` would give eventradio ownership of a socket the app still uses. If the server disconnects the namespace, your app decides whether to reconnect. Use [needsOwner](api.md#socketiooptions) to hear when the socket becomes inactive.

## Keep a WebSocket client

`webSocket` always owns the socket it opens. Do not return your existing socket from `make`. Instead, keep the old `message` handler and reconnect loop. Let them pass one event to a [local input](api.md#local).

Suppose the handler already parses `{"event":"unread","data":3}` and calls `receive(packet.data)` for `unread`. Replace just that callback. Keep the same callback when your app replaces the underlying WebSocket.

```ts
import { createClient } from "eventradio";
import { local } from "eventradio/local";

function count(raw: unknown) {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
    throw new Error("mail.unread: Send a nonnegative integer.");
  return raw;
}

type Show = (n: number) => void;

// Before: use oldReceiver(showBadge) as receive.
export function oldReceiver(show: Show) {
  return (raw: unknown) => show(count(raw));
}

// After: use the receive function returned by startMail(showBadge).
export function startMail(show: Show) {
  const input = local({ unread: count });
  const live = createClient({ mail: input.source });
  const unread = live.events.mail.unread;
  const stopBadge = unread.on(show);
  const receive = (raw: unknown) => input.raw("unread", raw);
  return { live, unread, stopBadge, receive };
}
```

The local input sees the payload, not the connection. Keep using the old disconnect indicator and refresh logic. A plain decoder leaves freshness `unknown`. On logout, remove the callback and call `live.end()`. Make a fresh input for the next login.

## Move the menu

Remove the menu's old socket listener. Pass `unread` from `startMail` to the menu instead. `unread.on(show)` sees only future events. A menu that opens after the first count can read the value immediately.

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

Call the returned function when the menu closes. The badge keeps receiving counts. Reopen the menu and check that it shows the latest count, including zero. In React, [useValue](api.md#usevalue) does the reading and cleanup for you.

Repeat for other events on this source. Add their rules to the same event map. If the app still uses the socket to send commands, you can stop here.

## Hand over reconnects when the source is ready

Only take this step when nothing else needs the old connection. At the next login, skip the old socket setup and retry loop for mail. Choose the replacement below for your server. Call `startMail(count, showBadge)` with the same decoder and badge. The menu needs no change.

**Socket.IO:** Instead of passing the existing socket, pass a factory. It returns a new socket with its own Manager on each attempt. The adapter disables Manager reconnection and installs listeners before connecting.

```ts
import { createClient, latest, type Decoder } from "eventradio";
import { socketIO } from "eventradio/socket-io";
import { io } from "socket.io-client";

export function startMail(count: Decoder<number>, show: (n: number) => void) {
  const mail = socketIO(
    () => io("https://inbox.example/mail", { forceNew: true, autoConnect: false }),
    { unread: latest(count) },
  );
  const live = createClient({ mail });
  const unread = live.events.mail.unread;
  const stopBadge = unread.on(show);
  return { live, unread, stopBadge };
}
```

**WebSocket:** Replace the local input and the old `message` handler with `webSocket`. It already reads the JSON shape above. Now it can detect a break, so use `latest` for the full count.

```ts
import { createClient, latest, type Decoder } from "eventradio";
import { webSocket } from "eventradio/websocket";

export function startMail(count: Decoder<number>, show: (n: number) => void) {
  const mail = webSocket("wss://inbox.example/mail", { unread: latest(count) });
  const live = createClient({ mail });
  const unread = live.events.mail.unread;
  const stopBadge = unread.on(show);
  return { live, unread, stopBadge };
}
```

For a server that needs a token, use the [Socket.IO login](recipes.md#a-socketio-session) or [WebSocket login](recipes.md#a-token-that-expires) instead. For other frames, [describe the protocol](recipes.md#your-own-protocol).

## Check a disconnect

Replace the old connection indicator with a check on the count itself. Keep the value subscriptions. Watching status alone does not start a connection.

```ts
import type { Channel } from "eventradio";

export function watchFreshness(unread: Channel<number>, markOutdated: (outdated: boolean) => void) {
  function render() {
    markOutdated(unread.status.getSnapshot().freshness !== "current");
  }
  const stop = unread.status.subscribe(render);
  render();
  return stop;
}
```

Disconnect mail while the badge and menu are visible. The count should stay marked out of date until a complete count arrives, even if the socket reconnects first. If the server sends only changes, fetch a new count on return instead. Check that chat still works. Then move the next source.
