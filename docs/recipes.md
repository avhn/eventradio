# Recipes

Each block is a complete file from the repository. Replace the example addresses and the meaning of each server reply with your own. The [API reference](api.md) lists the options.

- Already connected? [Move to eventradio in two steps](moving.md), or [borrow a store](#borrowing-a-store).
- Match a server's messages with [WebSocket](#your-own-protocol) or [Socket.IO](#socketio-prices-in-rooms).
- [Check a heartbeat](#checking-a-heartbeat-reply) or [confirm a Socket.IO room](#confirming-a-room-with-a-callback).
- Start with [polling](#from-polling-to-server-sent-events), [time reads beside a query cache](#timed-reads-with-a-query-cache) or [read an HTTP stream](#server-sent-events).
- [Validate a payload](#validating-with-a-schema), [move a source to a worker](#running-a-source-in-a-worker) or [share a connection across tabs](#sharing-a-connection-between-tabs).
- [Recover numbered trades](#numbered-trades) with a snapshot or pages of history.
- [Resume after sleep](#returning-to-the-app), [retry after the network returns](#retrying-after-a-network-return) or [use a clock for local checks](#a-clock-for-local-checks).
- [Handle push hints](#push-hints) or [refresh a query](#refreshing-a-tanstack-query-key).
- [Bind an inbox](#framework-bindings) in [React](#sharing-a-client-in-react), [Vue](#sharing-a-client-in-vue), [Svelte](#sharing-a-client-in-svelte), [Solid](#sharing-a-client-in-solid) or [Angular](#sharing-a-client-in-angular). [Test it offline](#testing-a-component).
- [Trace delivery](#tracing-delivery), [show the panel](#showing-the-panel), [serve a report](#serving-a-trace) or [repeat a failure](#repeating-a-failure).

## Your own protocol

Start with `webSocket(url, events)` if your server sends JSON like `{"event":"quote","key":"NOVA","data":12}` without being asked. If you can change the server and want subscriptions, use [channels](api.md#channels). Otherwise describe its messages with a [protocol](api.md#protocol). Here is how to fit one to the prices server below.

1. Write down one incoming frame. This server sends `{"NOVA":13,"LIME":8}`. Parse the text once in `read`. Return one packet per symbol, with `event: "quote"`, the symbol as `key` and the price as `data`. Return `undefined` for a frame you can ignore. Throw if the frame is invalid.
2. Choose the rule for one payload. `price` checks a finite number. A quote replaces the previous price for that symbol, so use `keyed(latest(price))`. For partial changes, leave off `latest`. If the server numbers them, see [ordered events](ordered.md).
3. Describe opening the connection. `hello` requests the whole list. `waitForReady` holds early events. Check the first list before returning the snapshot packet followed by `ready`. A broken list must never let the joins start.
4. Make `join` return the room name. This server accepts a join without replying. If yours answers, set `confirms: true` and return `joined` or `denied` from `read` with the join id. Have the server send the answer before the data.
5. Supply `leave` if the server can unsubscribe. If it cannot, leave it out. Releasing a joined room then plans a reconnect only for an owned connection. On a borrowed socket the owner must manage any remaining rooms. A server that sends everything needs neither `join` nor `leave`.
6. Add a heartbeat only if the server expects one. Here any incoming message answers `ping`. For a server that requires a specific reply, set `heartbeat.confirms` and return a `pong` packet for that reply.

## Prices in rooms

This server sends a snapshot before it accepts room names. Later frames may change several symbols at once. The list is `live.events.prices.snapshot` and the changes to one price are `live.events.prices.quote("NOVA")`. They are separate channels, and changes are never written into the list.

Call `watchPrice` before the opening list arrives. It shows the opening price, then each new quote. After a loss it hides the price until a new list or quote arrives. Never fall back to the old list. A room added later has to wait for a quote if it has no current price.

A fast switch from room A to B to C can share one [planned reconnect](architecture.md#planned-reconnects).

[examples/recipes/prices.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/prices.ts)

```ts
import { keyed, latest, type Channel } from "eventradio";
import { webSocket, type Frame, type Protocol, type SocketOptions } from "eventradio/websocket";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new Error("prices.quote: Send a finite price.");
  return raw;
}

function table(raw: unknown): raw is Record<string, unknown> {
  return !!raw && typeof raw === "object" && !Array.isArray(raw);
}

// Check the whole snapshot before allowing joins, even when nobody watches the snapshot itself.
class Snapshot {
  readonly prices: Record<string, number>;

  constructor(raw: unknown) {
    if (!table(raw)) throw new Error("prices.snapshot: Send a price for each symbol.");
    this.prices = Object.fromEntries(
      Object.entries(raw).map(([key, value]) => [key, price(value)]),
    );
  }
}

function snapshot(raw: unknown) {
  if (!(raw instanceof Snapshot)) throw new Error("prices.snapshot: Check the initial price list.");
  return raw.prices;
}

function read(frame: Frame) {
  if (typeof frame !== "string") throw new Error("prices.quote: Send JSON text.");
  const row: unknown = JSON.parse(frame);
  if (!table(row)) throw new Error("prices.quote: Send prices by symbol.");
  return row;
}

// First {"snapshot":{"NOVA":12}}, then changes such as {"NOVA":13,"LIME":8}.
const rooms: Protocol = {
  hello: () => ["snapshot"],
  waitForReady: true,
  join: ({ key }) => key,
  heartbeat: { everyMs: 10000, frame: () => "ping" },
  read(frame) {
    if (frame === "pong") return { type: "pong" };
    const row = read(frame);
    if ("snapshot" in row)
      return [{ event: "snapshot", data: new Snapshot(row.snapshot) }, { type: "ready" }];
    return Object.entries(row).map(([key, data]) => ({ event: "quote", key, data }));
  },
};

/** Read the first prices before joining rooms. This server has no way to leave one.
 * @example
 * const live = createClient({ prices: prices() });
 * live.events.prices.snapshot.on(console.log);
 * live.events.prices.quote("NOVA").on(console.log);
 */
export function prices(options: SocketOptions = {}) {
  return webSocket(
    "wss://prices.example/rooms",
    {
      snapshot: latest(snapshot),
      quote: keyed(latest(price)),
    },
    { ...options, protocol: rooms },
  );
}

/** Show each opening price and the changes that follow it. Hide the price after a loss.
 * @example
 * const { quote, snapshot } = createClient({ prices: prices() }).events.prices;
 * const stop = watchPrice("NOVA", quote("NOVA"), snapshot, console.log);
 */
export function watchPrice(
  symbol: string,
  quote: Channel<number>,
  snapshot: Channel<Record<string, number>>,
  show: (value: number | undefined) => void,
) {
  const status = quote.status.getSnapshot();
  let losses = status.losses;
  show(status.freshness === "current" ? quote.value.getSnapshot() : undefined);
  const stopStatus = quote.status.subscribe(() => {
    const next = quote.status.getSnapshot().losses;
    if (next === losses) return;
    losses = next;
    show(undefined);
  });
  // Only a new list can supply a baseline. A late subscriber waits for the next quote.
  const stopList = snapshot.on((row) => show(Object.hasOwn(row, symbol) ? row[symbol] : undefined));
  const stopQuote = quote.on(show);
  return () => {
    stopStatus();
    stopQuote();
    stopList();
  };
}
```

## GraphQL subscriptions

Count unread messages in one room over a GraphQL server. [Protocols](protocols.md#graphql-subscriptions) has the login and refusal rules.

[examples/recipes/graphql.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/graphql.ts)

```ts
import { createClient } from "eventradio";
import { graphql, subscription } from "eventradio/graphql";

/** Listen for the unread count in one room. End the client when the user signs out.
 * @example
 * const live = inbox("hall", () => "member", console.log);
 * live.end();
 */
export function inbox(room: string, token: () => string, show: (count: number) => void) {
  const unread = subscription("subscription ($room: ID!) { unread(room: $room) }", {
    variables: (room) => ({ room }),
    decode(data) {
      if (data && typeof data === "object" && "unread" in data && typeof data.unread === "number")
        return data.unread;
      throw new Error("chat.unread: Check that the server sends a number.");
    },
  });
  const chat = graphql(
    "wss://example.org/graphql",
    { unread },
    {
      connectionParams: () => ({ token: token() }),
    },
  );
  const live = createClient({ chat });
  live.events.chat.unread(room).on(show);
  return live;
}
```

## A Phoenix channel

Listen to one topic and check each message. [Protocols](protocols.md#phoenix-channels-and-supabase-realtime) covers private topics and Supabase Realtime.

[examples/recipes/phoenix.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/phoenix.ts)

```ts
import { createClient, keyed } from "eventradio";
import { phoenix, type PhoenixOptions } from "eventradio/phoenix";

function message(raw: unknown) {
  if (!raw || typeof raw !== "object" || !("text" in raw) || typeof raw.text !== "string")
    throw new TypeError("chat.message: Send an object with a text field.");
  return raw.text;
}

/** Listen to one room. Call the returned function when the reader leaves.
 * @example
 * const stop = readRoom("lobby", console.log);
 * stop();
 */
export function readRoom(name: string, show: (text: string) => void, options: PhoenixOptions = {}) {
  const chat = phoenix(
    "wss://chat.example/socket/websocket?vsn=2.0.0",
    { message: keyed(message) },
    options,
  );
  const live = createClient({ chat });
  live.events.chat.message(`room:${name}`).on(show);
  return live.end;
}
```

## Laravel events over Pusher

Listen for two Laravel events on one private channel. [Protocols](protocols.md#pusher-laravel-reverb-and-soketi) explains the signatures.

[examples/recipes/pusher.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/pusher.ts)

```ts
import { createClient, keyed } from "eventradio";
import { pusher, type PusherOptions } from "eventradio/pusher";

function order(raw: unknown) {
  if (!raw || typeof raw !== "object" || !("id" in raw) || typeof raw.id !== "number")
    throw new Error("orders: Include the order id as a number in each shipment event.");
  return raw.id;
}

/** Listen to two Laravel events on one private channel. Pass the app's signed authorization request.
 * @example
 * const live = orders(17, async () => ({ auth: "example:signature" }), console.log);
 * live.end();
 */
export function orders(
  account: number,
  authorize: NonNullable<PusherOptions["authorize"]>,
  show: (id: number) => void,
) {
  const shipment = keyed(order, (id: number) => `private-orders.${id}`);
  const feed = pusher(
    "wss://reverb.example.org/app/public-key",
    {
      // Echo adds the namespace when you listen for OrderShipped.
      "App\\Events\\OrderShipped": shipment,
      // Echo's leading dot in .order.sent is not part of a custom broadcast name.
      "order.sent": shipment,
    },
    { authorize },
  );
  const live = createClient({ orders: feed });
  live.events.orders["App\\Events\\OrderShipped"](account).on(show);
  live.events.orders["order.sent"](account).on(show);
  return live;
}
```

## A SignalR stream

Watch one price through a server stream. [Protocols](protocols.md#aspnet-core-signalr) explains tokens and group calls.

[examples/recipes/signalr.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/signalr.ts)

```ts
import { createClient, keyed, latest } from "eventradio";
import { signalR } from "eventradio/signalr";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new Error("prices.Quote: Send a finite price.");
  return raw;
}

/** Listen to the hub's Prices(symbol) stream until the caller stops it.
 * @example
 * const stop = watchPrice("NOVA", console.log);
 * stop();
 */
export function watchPrice(symbol: string, show: (price: number) => void) {
  const prices = signalR(
    "https://example.org/prices",
    { Quote: keyed(latest(price)) },
    { join: ({ key }) => ({ target: "Prices", arguments: [key], stream: true }) },
  );
  const live = createClient({ prices });
  live.events.prices.Quote(symbol).on(show);
  return live.end;
}
```

## A hub on Bun

`servePrices` returns the options for `Bun.serve` and the hub. The client sends `ping` often enough for the server's heartbeat. Its `read` handles the text `pong` before passing other frames to `channels.read`, which expects JSON. See [the server guide](server.md).

[examples/recipes/server-bun.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/server-bun.ts)

```ts
import { keyed } from "eventradio";
import { createHub, type HubConnection, type HubSocket } from "eventradio/server";
import { channels, webSocket } from "eventradio/websocket";

const events = { quote: keyed(Number) };

/** Serve public prices locally. Check private users and origins before upgrading a private feed.
 * @example
 * const { options, hub } = servePrices();
 * const server = Bun.serve(options);
 * await hub.publish("quote", "NOVA", 42);
 * await server.stop(true);
 */
export function servePrices() {
  const hub = createHub<typeof events>({
    authorize: (_, event, key) => event === "quote" && key === "NOVA",
    heartbeatMs: 30000,
  });
  const clients = new WeakMap<HubSocket, HubConnection>();
  const options = {
    hostname: "127.0.0.1",
    port: 0,
    fetch(request: Request, host: { upgrade(request: Request): boolean }) {
      if (!host.upgrade(request)) return new Response(null, { status: 400 });
    },
    websocket: {
      maxPayloadLength: 4096,
      open(socket: HubSocket) {
        clients.set(socket, hub.open(socket, null));
      },
      message(socket: HubSocket, frame: unknown) {
        clients.get(socket)?.message(frame);
      },
      close(socket: HubSocket) {
        clients.get(socket)?.close();
        clients.delete(socket);
      },
    },
  };
  return { options, hub };
}

/** Use explicit pongs when the server requires regular client traffic.
 * @example
 * const feed = pricesAt("ws://127.0.0.1:3000");
 */
export function pricesAt(url: string) {
  return webSocket(url, events, {
    protocol: {
      ...channels,
      heartbeat: { everyMs: 10000, frame: () => "ping", confirms: true },
      read: (frame) => (frame === "pong" ? { type: "pong" } : channels.read(frame)),
    },
  });
}
```

## A hub on Node.js

Pass each connection of a `ws` server to `connection`. The client's byte limit is three times the server's, so a frame that fills the server's queue still fits.

[examples/recipes/server-ws.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/server-ws.ts)

```ts
import { createHub, type HubSocket } from "eventradio/server";
import { channels, webSocket, type SocketOptions } from "eventradio/websocket";

const events = { note: String };
const bytes = 262144;

interface Peer extends HubSocket {
  addEventListener(name: "message", handle: (event: { data: unknown }) => void): void;
  on(name: "close" | "error", handle: () => void): void;
}

/** Serve one public channel on a local Node.js socket. Text frames arrive as strings through addEventListener.
 * @example
 * import { WebSocketServer } from "ws";
 * const server = new WebSocketServer({ host: "127.0.0.1", port: 0, maxPayload: 4096 });
 * const { connection, hub } = serveNotes();
 * server.on("connection", connection);
 * await hub.publish("note", "Hello");
 * server.close();
 */
export function serveNotes() {
  const hub = createHub<typeof events>({
    authorize: (_, event, key) => event === "note" && key === undefined,
    limits: { bytes },
  });
  function connection(socket: Peer) {
    const client = hub.open(socket, null);
    socket.addEventListener("message", ({ data }) => client.message(data));
    socket.on("close", client.close);
    socket.on("error", client.close);
  }
  return { hub, connection };
}

/** The server counts queued UTF-8 bytes. The client charges three bytes per UTF-16 code unit,
 * so even an ASCII frame the size of the server's entire queue fits this client.
 * @example
 * const feed = notesAt("ws://127.0.0.1:3000");
 */
export function notesAt(url: string, make?: SocketOptions["make"]) {
  return webSocket(url, events, {
    protocol: channels,
    limits: { count: 256, bytes: 3 * bytes, ageMs: 5000 },
    ...(make && { make }),
  });
}
```

## A hub on Deno

Serve the returned `fetch` with `Deno.serve`. The hub attaches to each socket once it opens.

[examples/recipes/server-deno.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/server-deno.ts)

```ts
import { createHub } from "eventradio/server";

/** Pass Deno.upgradeWebSocket and serve the returned handler with Deno.serve.
 * @example
 * const notes = denoNotes(Deno.upgradeWebSocket);
 * Deno.serve(notes.fetch);
 */
export function denoNotes(
  upgrade: (request: Request) => { socket: WebSocket; response: Response },
) {
  const hub = createHub<{ note: typeof String }>({
    authorize: (_, event, key) => event === "note" && key === undefined,
  });
  function fetch(request: Request) {
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket")
      return new Response(null, { status: 426 });
    const { socket, response } = upgrade(request);
    socket.onopen = () => {
      const client = hub.open(socket, null);
      socket.onmessage = ({ data }) => client.message(data);
      socket.onclose = socket.onerror = client.close;
    };
    return response;
  }
  return { hub, fetch };
}
```

## A hub in a Durable Object

This has run in Cloudflare's `workerd` runtime on a local machine, not on Cloudflare's network. Joins live in memory. After the object wakes from hibernation it closes the old sockets, so each client joins again and passes `authorize` again.

[examples/recipes/server-worker.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/server-worker.ts)

```ts
import { createHub, type HubConnection, type HubSocket } from "eventradio/server";

// Use the Durable Object's hibernation API, not socket.accept(). The platform owns the sockets.
interface RoomState<Socket extends HubSocket> {
  acceptWebSocket(socket: Socket): void;
  getWebSockets(): Socket[];
}

/** Forward the Durable Object's WebSocket callbacks to this room. On wake the in-memory
 * permissions are gone. A reconnect makes every client join and obtain permission again.
 * @example
 * function upgrade(room: NoteRoom<WebSocket>) {
 *   const pair = new WebSocketPair();
 *   room.accept(pair[1]);
 *   return new Response(null, { status: 101, webSocket: pair[0] });
 * }
 */
export class NoteRoom<Socket extends HubSocket> {
  /** Publish notes to sockets that have joined since the last wake. */
  readonly hub = createHub<{ note: typeof String }>({
    authorize: (_, event, key) => event === "note" && key === undefined,
  });
  private readonly clients = new WeakMap<Socket, HubConnection>();
  private readonly state: RoomState<Socket>;

  constructor(state: RoomState<Socket>) {
    this.state = state;
    for (const socket of state.getWebSockets()) {
      try {
        socket.close(4001);
      } catch {
        // An already closed socket must not prevent the others from reconnecting.
      }
    }
  }

  /** Accept the server half of a new pair after checking the upgrade request. */
  accept(socket: Socket) {
    this.state.acceptWebSocket(socket);
    this.clients.set(socket, this.hub.open(socket, null));
  }

  /** Pass one message from the platform to the socket that received it. */
  webSocketMessage(socket: Socket, frame: string | ArrayBuffer) {
    this.clients.get(socket)?.message(frame);
  }

  /** Stop forwarding messages after a socket error. */
  webSocketError(socket: Socket) {
    this.webSocketClose(socket);
  }

  /** Release this socket on close. */
  webSocketClose(socket: Socket) {
    this.clients.get(socket)?.close();
    this.clients.delete(socket);
  }
}
```

## Balances with history

The hub numbers each account's changes and keeps the latest two. It serves one change per page, so you can see paging and expiry quickly. See [history and recovery](server.md#history-and-recovery).

[examples/recipes/server-history.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/server-history.ts)

```ts
import { keyed } from "eventradio";
import { createHub } from "eventradio/server";

function natural(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

/** Use Number for an unnumbered amount. With history the client receives { at, data } instead.
 * Check both fields on live events and replay items before using them.
 * @example
 * const change = numberedAmount({ at: { epoch: 3, seq: 1 }, data: 25 });
 */
export function numberedAmount(raw: unknown) {
  if (raw && typeof raw === "object" && "at" in raw && "data" in raw) {
    const { at, data } = raw;
    if (
      at &&
      typeof at === "object" &&
      "epoch" in at &&
      "seq" in at &&
      natural(at.epoch) &&
      natural(at.seq) &&
      at.seq > 0 &&
      typeof data === "number" &&
      Number.isFinite(data)
    )
      return { at: { epoch: at.epoch, seq: at.seq }, data };
  }
  throw new TypeError("balances.delta: Check the position and the numeric amount.");
}

/** Share this event map with the WebSocket client. The hub supplies the position.
 * @example
 * const account = balanceEvents.delta.key("NOVA");
 */
export const balanceEvents = { delta: keyed(numberedAmount) };

/** Start a new epoch after losing the in-memory log. Pass the authenticated account to
 * both open and respond. Never take it from the requested key. This short log shows
 * how a reader can fall behind and need a new snapshot.
 * @example
 * const hub = balances(3);
 * await hub.publish("delta", "NOVA", 25);
 * const url = new URL("https://example.org/history?event=delta&key=NOVA");
 * const snapshot = await hub.respond(new Request(url), "NOVA");
 * url.searchParams.set("after", JSON.stringify({ epoch: 3, seq: 0 }));
 * const replay = await hub.respond(new Request(url), "NOVA");
 */
export function balances(epoch: number) {
  return createHub<typeof balanceEvents, string>({
    authorize: (account, event, key) => event === "delta" && key === account,
    pendingPerUser: { id: (account) => account, limit: 64 },
    history: {
      epoch,
      pageSize: 1,
      count: 2,
      initial: 0,
      reduce: (balance, change) => Number(balance) + Number(change),
    },
  });
}
```

## An event stream on Node.js

`node:http` does not take a `Response`. `write` copies the stream to the socket and waits when the socket is full. See [event streams](server.md#event-streams).

[examples/recipes/server-sse.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/server-sse.ts)

```ts
import { once } from "node:events";
import { createServer, type ServerResponse } from "node:http";
import { createStream } from "eventradio/server/sse";

/** Copy a streaming response without reading ahead of the socket.
 * @example
 * declare const target: ServerResponse;
 * await write(target, new Response("Ready"));
 */
export async function write(target: ServerResponse, response: Response) {
  const reader = response.body?.getReader();
  const controller = new AbortController();
  const { signal } = controller;
  function stop() {
    controller.abort();
    void reader?.cancel().catch(() => {});
  }
  target.once("close", stop).once("error", stop);
  try {
    if (target.destroyed) return;
    target.writeHead(response.status, Object.fromEntries(response.headers));
    // The stream can retire a slow reader before the socket drains.
    void reader?.closed.then(() => {
      if (target.writableNeedDrain) target.destroy();
    }, stop);
    while (reader) {
      const part = await reader.read();
      if (signal.aborted) return;
      if (part.done) break;
      if (!target.write(part.value)) await once(target, "drain", { signal });
    }
    target.end();
  } finally {
    target.off("close", stop).off("error", stop);
    if (!signal.aborted) stop();
    reader?.releaseLock();
  }
}

/** Serve one public feed. A new server needs a greater epoch when it loses its history.
 * @example
 * const { server, publish } = notices(3);
 * server.listen(3000, "127.0.0.1");
 * publish("note", "Welcome");
 */
export function notices(epoch: number) {
  const feed = createStream<{ note: string }>({ history: { epoch, count: 100 } });
  const server = createServer((incoming, outgoing) => {
    if (incoming.method !== "GET") return outgoing.writeHead(405, { Allow: "GET" }).end();
    const last = incoming.headers["last-event-id"];
    const request = new Request("http://localhost/notices", {
      headers: typeof last === "string" ? { "Last-Event-ID": last } : {},
    });
    void write(outgoing, feed.respond(request)).catch(() => outgoing.destroy());
  });
  return { server, publish: feed.publish };
}
```

## Numbered trades

Use `createClient({ market: market(fetch) })`. Each symbol has its own sequence. Subscribe to `live.events.market.trade("NOVA")`. Its `on` handler sees individual trades. Read `value.getSnapshot()?.state` for total volume and check `status` before showing it as current.

The server confirms the join id before the client requests `/snapshot?symbol=NOVA`. The snapshot gives the position and total, for example `{"seq":41,"volume":100}`. A live trade has the same fields but its volume is just the change.

After a gap, `/range` returns trades after the last accepted position. A 410 means history expired, so the client requests a new snapshot. Here a 403 is a permanent refusal. See [what the server must send](ordered.md#subscribe-before-reading) and [how to page through history](ordered.md#fill-a-gap).

[examples/recipes/ordered.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/ordered.ts)

```ts
import { keyed } from "eventradio";
import { ordered, type Recovery, type Replay } from "eventradio/ordered";
import { channels, webSocket, type SocketOptions } from "eventradio/websocket";

type Load = (url: string, init: RequestInit) => Promise<Response>;

function invalid(): never {
  throw new Error("market.trade: Check the trade numbers and volume returned for this symbol.");
}

function read(raw: unknown) {
  if (
    !raw ||
    typeof raw !== "object" ||
    !("seq" in raw) ||
    typeof raw.seq !== "number" ||
    !("volume" in raw) ||
    typeof raw.volume !== "number" ||
    !Number.isFinite(raw.volume)
  )
    invalid();
  return { seq: raw.seq, volume: raw.volume };
}

async function body(response: Response, limit: number): Promise<unknown> {
  if (!response.ok || !response.body) invalid();
  const reader = response.body.getReader();
  const bytes = new Uint8Array(limit);
  let used = 0;
  try {
    for (;;) {
      const part = await reader.read();
      if (part.done) return JSON.parse(new TextDecoder().decode(bytes.subarray(0, used)));
      if (used + part.value.length > limit) invalid();
      bytes.set(part.value, used);
      used += part.value.length;
    }
  } finally {
    await reader.cancel();
  }
}

/** This market numbers trades separately for each symbol. It confirms a join by id
 * before serving a snapshot or a range. A snapshot contains the total volume so far.
 * @example
 * import { createClient } from "eventradio";
 * const live = createClient({ market: market(fetch) });
 * const trades = live.events.market.trade("NOVA");
 * trades.on(change => console.log(change.volume));
 * trades.value.subscribe(() => console.log(trades.value.getSnapshot()?.state));
 * window.addEventListener("pagehide", live.end, { once: true });
 */
export function market(load: Load, options: SocketOptions = {}) {
  async function get(path: "snapshot" | "range", request: Recovery) {
    const url = new URL(`https://market.example/${path}`);
    url.searchParams.set("symbol", request.key!);
    if (path === "range") {
      if (typeof request.after !== "number") invalid();
      url.searchParams.set("after", String(request.after));
      url.searchParams.set("limit", String(Math.min(100, request.limits.count)));
      if (request.next) url.searchParams.set("next", request.next);
    }
    const response = await load(url.href, { signal: request.signal, cache: "no-store" });
    if (!response.ok || request.signal.aborted) void response.body?.cancel().catch(() => {});
    if (request.signal.aborted) invalid();
    return response;
  }

  const trade = ordered({
    mode: "dense",
    decode: read,
    position: (change) => change.seq,
    async snapshot(request) {
      const response = await get("snapshot", request);
      return response.status === 403 ? "refused" : body(response, request.limits.bytes);
    },
    readSnapshot(raw) {
      const { seq, volume } = read(raw);
      return { at: seq, state: volume };
    },
    apply: (total, trade) => total + trade.volume,
    async replay(request): Promise<Replay> {
      const response = await get("range", request);
      if (response.status === 410) return "expired";
      if (response.status === 403) return "refused";
      const page = await body(response, request.limits.bytes);
      if (
        !page ||
        typeof page !== "object" ||
        !("head" in page) ||
        typeof page.head !== "number" ||
        !("end" in page) ||
        typeof page.end !== "number" ||
        !("items" in page) ||
        !Array.isArray(page.items)
      )
        invalid();
      const { head, end, items } = page;
      if (!("next" in page)) return { head, end, items };
      if (typeof page.next !== "string") invalid();
      return { head, end, items, next: page.next };
    },
  });
  return webSocket(
    "wss://market.example/live",
    { trade: keyed(trade) },
    { ...options, protocol: channels },
  );
}
```

## A token that expires

This chat server expects a login frame, then sends `session.ready`. A line can arrive before that answer. It waits and reaches the listener only if the attempt succeeds. Read the token again on every attempt. Refresh it when `refresh` is true and stop the lookup if `signal` is aborted. The names `TOKEN_EXPIRED` and `SESSION_REVOKED` are reserved by this server. Use the `close` option instead if your server signals refusal with a close code.

[examples/recipes/chat.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/chat.ts)

```ts
import { webSocket, type Protocol, type SocketOptions } from "eventradio/websocket";

function message(raw: unknown) {
  if (typeof raw !== "string") throw new Error("chat.message: Send a line of text.");
  return raw;
}

const session: Protocol = {
  waitForReady: true,
  read(frame) {
    if (frame === "session.ready") return { type: "ready" };
    if (frame === "TOKEN_EXPIRED") return { type: "fail", how: "refresh" };
    if (frame === "SESSION_REVOKED") return { type: "fail", how: "refused" };
    return { event: "message", data: frame };
  },
};

/** Get a token for each connection. Return null once the user has to sign in again.
 * @example
 * const live = createClient({ chat: chat(async () => "example") });
 * live.events.chat.message.on(console.log);
 */
export function chat(
  token: (signal: AbortSignal, refresh: boolean) => Promise<string | null>,
  options: SocketOptions = {},
) {
  return webSocket(
    async ({ signal, refresh }) => {
      const login = await token(signal, refresh);
      if (login === null) return "refused";
      return { url: "wss://chat.example/session", login: JSON.stringify({ login }) };
    },
    { message },
    { ...options, protocol: session },
  );
}
```

Changing a token in storage does not disturb a working socket. `refresh` asks for a new token on the next attempt. `now` suits an app that already has a replacement. Repeated failures [back off](architecture.md#retries-and-minimum-waits). If the login is gone for good, the function you pass to `webSocket` returns `"refused"`. Here it does so when your token reader returns `null`. Throwing an error there leads to another attempt.

## Switching users

Use this with the chat server above. Give each login its own token reader. Pass the old client to `switchUser` before displaying the next account. Save it next to `chat.ts`. If Node.js runs the TypeScript files directly, change the import of `./chat.js` to `./chat.ts`. A late token for the previous account cannot open another socket. On logout without a new account call `live.end()` and remove the old screen. Clear any copies of messages in your app too.

[examples/recipes/session.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/session.ts)

```ts
import { createClient, type Options, type Session } from "eventradio";
import type { SocketOptions } from "eventradio/websocket";
import { chat } from "./chat.js";

/** Retire the previous login before making the next one available to the screen.
 * @example
 * const first = switchUser(undefined, async () => "first");
 * const second = switchUser(first, async () => "second");
 * second.end();
 */
export function switchUser(
  previous: Session | undefined,
  token: (signal: AbortSignal, refresh: boolean) => Promise<string | null>,
  options: Options & Pick<SocketOptions, "make"> = {},
) {
  previous?.end();
  return createClient({ chat: chat(token, options) }, options);
}
```

## Refetch after a change

Some servers know which keys changed and leave the values to an HTTP endpoint. This one sends a JSON list such as `["stars","reads"]` after a request for a snapshot. It sends shorter lists after that. Call `counters` with your refetch function and end the returned client on logout. The next connection asks for the list again, so a missed change can be picked up by the new fetch.

[examples/recipes/counters.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/counters.ts)

```ts
import { createClient, type Options } from "eventradio";
import { webSocket, type Protocol, type SocketOptions } from "eventradio/websocket";

function name(raw: unknown) {
  if (typeof raw !== "string" || !raw) throw new Error("counters.changed: Send a counter name.");
  return raw;
}

// The first list names all counters. Later lists name only those that changed.
const updates: Protocol = {
  hello: () => ["snapshot"],
  read(frame) {
    if (typeof frame !== "string") throw new Error("counters.changed: Send JSON text.");
    const keys: unknown = JSON.parse(frame);
    if (!Array.isArray(keys)) throw new Error("counters.changed: Send a list of names.");
    return keys.map((data: unknown) => ({ event: "changed", data }));
  },
};

/** Ask for a fresh list on each connection and refetch every key in it.
 * @example
 * const live = counters(key => console.log("Refresh", key));
 * live.end();
 */
export function counters(
  refetch: (key: string) => void,
  options: Options & Pick<SocketOptions, "make"> = {},
) {
  const counters = webSocket(
    "wss://counts.example/live",
    { changed: name },
    { ...options, protocol: updates },
  );
  const live = createClient({ counters }, options);
  live.events.counters.changed.on(refetch);
  return live;
}
```

## Socket.IO prices in rooms

Pass a Socket.IO 4 namespace socket to [socketIO](api.md#socketio). The app keeps control of the connection and can still send messages with acknowledgements. `needsOwner` tells you once when the socket is inactive. A successful connection resets that notice. Even if Socket.IO reports `recovered`, a new connection alone cannot make a channel current.

By default the event name selects the decoder and its first argument is the data. A custom `protocol` sees `[name, ...args]`. Use `bytes` to measure a frame if the [default estimate](architecture.md#limits) does not fit your data. If the server asks for an acknowledgement, eventradio drops the callback before `read` and never answers. Answer with your own listener on the socket.

On a shared socket, leave Socket.IO packet `retries` off unless the server acknowledges every queued control frame, including joins, leaves and heartbeats. An unanswered join can block an app message behind it. This option is separate from Manager reconnection. The adapter does not change either setting on a borrowed socket.

For an owned connection, pass a factory instead. Use `forceNew: true` (or `multiplex: false`) for a dedicated Manager, and `autoConnect: false` to attach before login. The adapter turns off Manager reconnection. Only eventradio schedules retries.

The server sends `snapshot` with one object, for example `socket.emit("snapshot", { NOVA: 12, LIME: 8 })`. An array is invalid. The client joins a room by emitting its symbol. The server can then send `socket.emit("NOVA", { NOVA: 13 })`. Subscribe before the snapshot to receive the opening price. For later joins, have the server send a current price on entry.

There is no leave message, so use an owned connection. The client sends `ping` every ten seconds. The server must answer the callback, for example with `socket.on("ping", ack => ack())`. A price change does not answer it.

[examples/recipes/socket-prices.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/socket-prices.ts)

```ts
import { keyed, latest } from "eventradio";
import { socketIO, type SocketProtocol } from "eventradio/socket-io";
import { io } from "socket.io-client";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new Error("prices.quote: Send a finite price.");
  return raw;
}

function quotes(raw: unknown, initial: boolean) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw))
    throw new Error("prices.quote: Send prices by symbol.");
  return Object.entries(raw).map(([key, data]: [string, unknown]) => {
    if (initial) price(data); // Check the whole list before any room can join.
    return { event: "quote", key, data };
  });
}

const rooms: SocketProtocol = {
  hello: () => [["snapshot"]],
  waitForReady: true,
  join: ({ key }) => (key === undefined ? undefined : [key]),
  heartbeat: { everyMs: 10000, frame: () => ["ping"], confirms: true },
  read([name, data]) {
    const initial = name === "snapshot";
    const changes = quotes(data, initial);
    return initial ? [...changes, { type: "ready" }] : changes;
  },
};

/** Ask for the full price list before joining rooms. This server has no leave message.
 * @example
 * const live = createClient({ prices: prices() });
 * live.events.prices.quote("NOVA").on(console.log);
 */
export function prices(make = io) {
  return socketIO(
    () => make("https://market.example/prices", { forceNew: true, autoConnect: false }),
    { quote: keyed(latest(price)) },
    { protocol: rooms },
  );
}
```

## Checking a heartbeat reply

Use `protocol.heartbeat.immediate` to send the first ping once the source is ready, after early input and queued join requests. It does not wait for join replies. Without `immediate`, the first ping waits one period. There is only one reply outstanding, and missed pings do not play back after sleep.

For a checked Socket.IO callback, set `heartbeat.confirms: true` and supply `acks.heartbeat`. Here the server must call `ack("ok")`. `accept` must return exactly `true`, synchronously and before `answerTimeoutMs` expires. A promise cannot confirm the heartbeat, even if it resolves to `true`. The client reports a `listener` problem through `onError` when it settles. Socket.IO errors, late replies and rejected answers do not confirm the heartbeat. A transport ping, a pong packet or an ordinary event cannot stand in for the callback.

This works with a borrowed or owned Socket.IO socket. If the socket runs in a worker or in the tab owner, the check and `onRoundTrip` run there too. `onRoundTrip` receives milliseconds from the emit to callback entry. It does not include time spent checking the reply. A valid heartbeat proves the link answered, not that a room is joined or a value is current.

[examples/recipes/socket-heartbeat.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/socket-heartbeat.ts)

```ts
import { socketIO, type Socket } from "eventradio/socket-io";

/** Check a server that calls its heartbeat callback with the single argument "ok".
 * @example
 * declare const socket: Socket;
 * const feed = checkedFeed(socket, console.log);
 */
export function checkedFeed(socket: Socket, onRoundTrip: (ms: number) => void) {
  return socketIO(
    socket,
    { count: Number },
    {
      protocol: {
        read: ([event, data]) => ({ event, data }),
        heartbeat: { everyMs: 10000, immediate: true, confirms: true, frame: () => ["ping"] },
      },
      acks: { heartbeat: { accept: (args) => args.length === 1 && args[0] === "ok", onRoundTrip } },
    },
  );
}
```

## Confirming a room with a callback

Use an owned Socket.IO factory with a fresh socket and a dedicated Manager. `acks.room` needs the same owner to hold input for a join and to confirm cleanup before reusing the room. A borrowed socket leaves membership with its owner. The tab and worker relays do not support this join and cleanup flow. Use a direct owned source instead.

The server calls `ack("ok")` after entering or leaving a room. Check the reply in `classifyJoin` or `acceptLeave` without returning a promise. Return `denied` only if the reply proves there is no membership to clean up. A queue update has no room. Returning `undefined` from `room` keeps the ordinary protocol for that event.

The source drops room data from before the request. It holds later messages until the join succeeds. Held messages and valid join answers reset `silenceMs`. They cannot replace a checked heartbeat reply. The smaller of the room and source limits applies. If `room` throws or returns an invalid setup, check the `cause` of the `listener` problem in `onError`.

The source reserves space for cleanup before sending each join. The reservations share `maxKeys` and the source count and byte limits. When space runs out, a new opening can wait for a pending leave to free it. The wait and the join share one `joinTimeoutMs` deadline. It ends early when no leave is pending any more. A room held by `keepMs` still uses its place. Unacknowledged leaves can fill the budget until the next connection.

Read `line(key).status.getSnapshot().joinFailure` when the room is `waiting`. The connection and other rooms can still be active.

- `retryable`: show that the room could not open and offer Retry. This includes a timeout, a reply the app cannot accept, a full buffer, or a held message reaching `limits.ageMs`. That limit defaults to 5000 ms, shorter than the 10000 ms join timeout. The next connection can try again if a listener still wants the room. It does not retry on a timer on the same connection.
- `denied`: the client clears the value and sets freshness to `unknown`. Show that access was denied and do not offer an automatic retry. A reconnect does not clear the denial. Try again only after access changes or the user makes a new request.

To try on the same connection, release the last event or value listener and then listen again. Watching status does not keep the room open. The example sets `keepMs: 0` to send the leave immediately. Keep the 100 ms default if a quick remount should reuse a healthy room.

A new opening of the same room waits for the previous leave. It can retry cleanup once only if time remains after that leave fails. Each leave uses `answerTimeoutMs`. Both timeouts default to 10000 ms, so an immediate return can expire with the first unanswered leave, without a retry. Until cleanup succeeds, the source does not send a new join for that room on the same socket.

With `acks`, `joinTimeoutMs` and `answerTimeoutMs` cannot exceed 2147483647 ms. The Socket.IO callback timer has that limit.

[examples/recipes/socket-rooms.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/socket-rooms.ts)

```ts
import { keyed } from "eventradio";
import { socketIO, type Socket } from "eventradio/socket-io";

/** Keep the queue live even if the server refuses one room.
 * @example
 * declare const open: () => Socket;
 * const feed = roomFeed(open);
 */
export function roomFeed(open: () => Socket) {
  return socketIO(
    open,
    { queue: Number, line: keyed(String) },
    {
      keepMs: 0,
      protocol: {
        read: ([name, first, text]) => {
          if (name === "queue") return { event: name, data: first };
          if (name === "line" && typeof first === "string" && typeof text === "string")
            return { event: name, key: first, data: text };
        },
      },
      acks: {
        room({ event, key }) {
          if (event !== "line") return;
          return {
            join: ["enter", key],
            leave: ["exit", key],
            classifyJoin: ([result]) =>
              result === "ok" ? "joined" : result === "denied" ? "denied" : "retryable",
            acceptLeave: ([result]) => result === "ok",
            limits: { count: 32, bytes: 16384, ageMs: 3000 },
          };
        },
      },
    },
  );
}
```

## A Socket.IO session

The chat server reports the same codes in `connect_error.data` during login and in a `session.error` event before closing. Read a token on each attempt. Only `session.ready` releases the lines that arrived early. A server disconnect without an error code leads to an ordinary retry.

[examples/recipes/socket-chat.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/socket-chat.ts)

```ts
import type { Decision } from "eventradio";
import { socketIO, type SocketProtocol } from "eventradio/socket-io";
import { io } from "socket.io-client";

function message(raw: unknown) {
  if (typeof raw !== "string") throw new Error("chat.message: Send a line of text.");
  return raw;
}

function decision(data: unknown): Decision {
  if (data && typeof data === "object" && "code" in data) {
    if (data.code === "TOKEN_EXPIRED") return "refresh";
    if (data.code === "SESSION_REVOKED") return "refused";
  }
  return "retry";
}

const session: SocketProtocol = {
  waitForReady: true,
  read([event, data]) {
    if (event === "session.ready") return { type: "ready" };
    if (event === "session.error") return { type: "fail", how: decision(data) };
    if (event === "message") return { event, data };
  },
};

/** Read a token for each attempt. The server can reject it during login or just before closing.
 * @example
 * const live = createClient({ chat: chat(() => Promise.resolve("example")) });
 * live.events.chat.message.on(console.log);
 */
export function chat(
  token: (signal: AbortSignal, refresh: boolean) => Promise<string | null>,
  make = io,
) {
  return socketIO(
    async ({ signal, refresh }) => {
      const value = await token(signal, refresh);
      if (signal.aborted || value === null) return "refused";
      return make("https://town.example/chat", {
        forceNew: true,
        autoConnect: false,
        auth: { token: value },
      });
    },
    { message },
    {
      protocol: session,
      classify: (reason) => (typeof reason === "string" ? "retry" : decision(reason.data)),
    },
  );
}
```

## A second Socket.IO namespace

The counters server uses the same host as chat. Give each namespace its own source and Manager so that a chat refusal cannot stop the counters. The first `changed` event lists every key. Later events name only the counters to refetch.

[examples/recipes/socket-counters.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/socket-counters.ts)

```ts
import { createClient, type Options } from "eventradio";
import { socketIO, type SocketProtocol } from "eventradio/socket-io";
import { io } from "socket.io-client";

function name(raw: unknown) {
  if (typeof raw !== "string" || !raw) throw new Error("counters.changed: Send a counter name.");
  return raw;
}

const updates: SocketProtocol = {
  hello: () => [["snapshot"]],
  read([event, keys]) {
    if (event !== "changed") return;
    if (!Array.isArray(keys)) throw new Error("counters.changed: Send a list of names.");
    return keys.map((data: unknown) => ({ event, data }));
  },
};

/** Ask for all counter names once per connection and refetch each changed key.
 * @example
 * const live = counters(key => console.log("Refresh", key));
 * live.end();
 */
export function counters(refetch: (key: string) => void, options: Options = {}, make = io) {
  const counters = socketIO(
    () => make("https://town.example/counters", { forceNew: true, autoConnect: false }),
    { changed: name },
    { protocol: updates },
  );
  const live = createClient({ counters }, options);
  live.events.counters.changed.on(refetch);
  return live;
}
```

## From polling to server-sent events

Use `poll` for a read you can repeat. It makes another request even after a successful answer. For a single streamed reply, see how to block redirects and stop retries in [one request with one answer](moving.md#one-request-with-one-answer).

Start with `createClient({ inbox: pollInbox(fetch) })`. This inbox sends one or more full counts in a header, for example `X-Unread: 3, 4, 0`. The listener sees them in order. `equal: Object.is` skips consecutive equal inputs. A `HEAD` request needs no response body.

The app chooses `nextMs` after each answer. Here it waits five seconds after a change and thirty after a 304. Pass through `Retry-After` on success or failure. The client caps that header at 24 hours, not `nextMs`. To stop polling while hidden, pass `{ lifecycle: page({ pauseAfterMs: 0 }) }` to `createClient`. The next request waits for the aborted one to settle.

Use `conditional: true` for a snapshot. After release, a new subscription needs the full count, not a 304 for an old `ETag`. A 304 or a response without `change` cannot set or clear the ETag. Leave `conditional` off for a stream cursor that must survive release.

One cursor covers the source. Return one change or a list in `change`. Keep a listener for each required event. The cursor can pass unsubscribed names and does not wait for listeners to finish.

If an ordinary decoder throws or returns `undefined` and the channel stays subscribed, delivery continues and the stream cursor can advance. If an `ordered` decoder rejects a change, delivery stops and the channel rejoins. The next poll uses the old stream cursor, as it does after a pause or lost subscription during delivery. Either kind of rejection clears a conditional ETag. Earlier changes can repeat on retry. [Check operation ids](architecture.md#polling) in the listener before applying side effects.

When the server starts sending `event: unread` with a count in `data:`, replace `pollInbox(fetch)` with `streamInbox(fetch)`. The decoder and every listener on `live.events.inbox.unread` stay the same.

[examples/recipes/poll.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/poll.ts)

```ts
import { latest } from "eventradio";
import { poll } from "eventradio/poll";
import { sse, type StreamFetch } from "eventradio/sse";

const events = {
  unread: latest((raw) => {
    if (typeof raw !== "string" || !/^\d+$/.test(raw) || !Number.isSafeInteger(Number(raw)))
      throw new Error("inbox.unread: Send a nonnegative integer as text.");
    return Number(raw);
  }),
};

/** Read the counts in order from the comma-separated X-Unread header.
 * This endpoint denies access permanently with a 403.
 * @example
 * import { createClient } from "eventradio";
 * const live = createClient({ inbox: pollInbox(fetch) });
 * live.events.inbox.unread.on(console.log);
 * live.end();
 */
export function pollInbox(load: (url: string, init: RequestInit) => Promise<Response>) {
  return poll(
    async ({ signal, cursor }) => {
      const { status, headers } = await load("https://inbox.example/count", {
        method: "HEAD",
        cache: "no-store",
        signal,
        headers: cursor ? { "If-None-Match": cursor } : {},
      });
      const retryAfter = headers.get("Retry-After");
      if (status === 403) return { failure: "refused" };
      if (status === 304) return { status, nextMs: 30000, retryAfter };
      if (status !== 200) return { failure: "retry", retryAfter };
      return {
        nextMs: 5000,
        retryAfter,
        cursor: headers.get("ETag"),
        change: (headers.get("X-Unread") ?? "").split(",").map((count) => ({
          event: "unread" as const,
          raw: count.trim(),
        })),
      };
    },
    events,
    { conditional: true, equal: Object.is },
  );
}

/** Use this source instead when the server can send an unread event for each change.
 * @example
 * import { createClient } from "eventradio";
 * const live = createClient({ inbox: streamInbox(fetch) });
 * live.events.inbox.unread.on(console.log);
 * live.end();
 */
export function streamInbox(fetch: StreamFetch) {
  return sse("https://inbox.example/events", events, { fetch });
}
```

## Server-sent events

`sse` reconnects when a 200 response stream ends. If your `fetch` sends a POST, both reconnects and redirects can repeat the command. For a finite reply, block redirects with `redirect: "error"` in the plan and stop retries as in [one request with one answer](moving.md#one-request-with-one-answer).

Use this when a server accepts a bearer token on a GET and responds with `Content-Type: text/event-stream`. Pass `fetch` and your token reader to `alerts`. An `event: alert` line followed by `data: Rain` and a blank line delivers `"Rain"` to `alert`. Leave off `event:` to deliver to `message`. Both share the request. This server uses short ASCII ids, a renewable 401 and a permanent 403.

[examples/recipes/alerts.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/alerts.ts)

```ts
import { sse, type StreamFetch } from "eventradio/sse";

/** Read named alerts over one authenticated stream.
 * @example
 * const feed = alerts(fetch, async () => "example");
 */
export function alerts(
  fetch: StreamFetch,
  token: (signal: AbortSignal, refresh: boolean) => Promise<string>,
) {
  return sse(
    async ({ signal, refresh }) => ({
      url: "https://inbox.example/alerts",
      headers: { Authorization: `Bearer ${await token(signal, refresh)}` },
    }),
    { alert: String, message: String },
    {
      fetch,
      asciiIds: true,
      classify: (status) => (status === 401 ? "refresh" : status === 403 ? "refused" : "retry"),
    },
  );
}
```

The client sets `Accept` and `Last-Event-ID` itself. An empty id clears the previous one. A server can use the id to resume the feed, but the app still needs a way to fetch fresh data after a break. For JSON in `data:`, parse the text in your decoder and check the result before returning it.

By default `sse` blocks redirects only when the plan adds its own headers, not for `Last-Event-ID` or `credentials: "include"` alone. Set `redirect: "error"` to block all redirects or `redirect: "follow"` only if you trust every destination. A blocked redirect is reported and retried unless `classify` says otherwise.

## Validating with a schema

Install Zod with `npm install zod` or `bun add zod`. Pass a synchronous Standard Schema v1 validator to `schema`. eventradio also tests Valibot and ArkType. For `{"event":"quote","key":"NOVA","data":{"last":"17.25"}}`, listeners get the validator's output type: `last` is a number and a missing `currency` becomes `"USD"`.

If `last` is `"not-a-price"`, [onError](api.md#options) receives `market.quote reported decode. Check the input at last.` No listener receives the rejected quote. An existing value becomes stale; check `quote.status.getSnapshot().freshness`.

A problem omits raw field values and the validator's message. It shows a field path when available and may shorten it. Dictionary keys may appear when their values fail validation. Do not put account IDs or other private data in custom issue paths. If validation returns a promise, the adapter reports that it needs a synchronous schema.

[examples/recipes/schema.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/schema.ts)

```ts
import { keyed, latest } from "eventradio";
import { schema } from "eventradio/schema";
import { webSocket, type SocketOptions } from "eventradio/websocket";
import { z } from "zod";

const Price = z.object({
  last: z
    .string()
    .regex(/^\d+(\.\d+)?$/)
    .transform(Number)
    .pipe(z.number()),
  currency: z.string().default("USD"),
});

/** Read a price sent as text. Each quote replaces the last one for that symbol.
 * @example
 * import { createClient } from "eventradio";
 * const live = createClient({ market: quotes() });
 * live.events.market.quote("NOVA").on(({ last, currency }) => console.log(last.toFixed(2), currency));
 * window.addEventListener("pagehide", () => live.end(), { once: true });
 */
export function quotes(options: SocketOptions = {}) {
  return webSocket("wss://prices.example/quotes", { quote: keyed(latest(schema(Price))) }, options);
}
```

## Running a source in a worker

Save the files below as `worker.ts` and `market-worker.ts`. Call [fromWorker](api.md#fromworker) in the page and [serveWorker](api.md#serveworker) in a dedicated Web Worker. The `market` key in `createClient` must match the `market` key in `serveWorker`. In the worker, use `webSocket`, `sse`, `poll` or your own adapter.

Vite and webpack build the worker from the `new Worker(new URL(...))` line. Name the source file in it: `./market-worker.ts`.

Without such a bundler, build both files with `bun build worker.ts market-worker.ts --target browser --outdir public` and serve `public/` as static files. The page then loads `/worker.js`, which starts `/market-worker.js`. In a module script, import `watchPrices` from `./worker.js`, call it as `const desk = watchPrices()` and end it with `desk.end()` on logout.

Provide a same-origin `POST /market-token` endpoint that uses the page's login and returns the token as text. When the request body has `{"refresh":true}`, return a fresh token rather than the rejected one. Pass the attempt's `signal` to `fetch` so ending the attempt cancels the lookup. In this example, the WebSocket server uses close code `4401` to request a refresh and `4403` to refuse access. Match the close codes to your server.

After accepting `{"login":"sample"}`, the WebSocket server sends `{"type":"ready"}`. For `{"join":"quote","key":"NOVA","id":7}`, send `{"type":"joined","id":7}` with the actual join id. Then send quotes like `{"event":"quote","key":"NOVA","data":17}`.

The worker opens the connection and parses frames. By default it sends raw inputs that the browser must be able to copy by structured cloning. With `decode: "worker"`, use matching event definitions and return outputs that structured cloning preserves. Do not reuse transferred buffers. The page calls listeners and retries owned attempts. A borrowed adapter keeps its owner's connection policy inside the worker. With [tab sharing](#sharing-a-connection-between-tabs), each tab decodes the raw input even if you selected worker decoding.

Copying messages back to the page costs time. A worker can help with large frames, expensive parsing or decoding, or a busy page. Measure with your own messages before switching.

[examples/recipes/worker.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/worker.ts)

```ts
import { createClient, keyed, latest } from "eventradio";
import { fromWorker, type WorkerOptions } from "eventradio/worker";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new TypeError("market.quote: Send a finite number as data.");
  return raw;
}

const readToken: NonNullable<WorkerOptions["token"]> = async ({ signal, refresh }) => {
  const response = await fetch("/market-token", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ refresh }),
    signal,
  });
  if (!response.ok) throw new Error("market.quote: Check the credential endpoint.");
  return response.text();
};

/** Start a page session. Read the current credential only when the worker asks for it.
 * @example
 * const desk = watchPrices();
 * window.addEventListener("pagehide", () => desk.end(), { once: true });
 */
export function watchPrices(token = readToken) {
  const market = fromWorker(
    () => new Worker(new URL("./market-worker.js", import.meta.url), { type: "module" }),
    { quote: keyed(latest(price)) },
    { token, decode: "worker" },
  );
  const desk = createClient({ market });
  desk.events.market.quote("NOVA").on((price) => console.log(price));
  return desk;
}
```

[examples/recipes/market-worker.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/market-worker.ts)

```ts
import { keyed, latest } from "eventradio";
import { channels, webSocket } from "eventradio/websocket";
import { serveWorker } from "eventradio/worker";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new TypeError("market.quote: Send a finite number as data.");
  return raw;
}

// This server uses 4401 to request fresh credentials and 4403 to refuse access.
serveWorker({
  market: (token) =>
    webSocket(
      async () => ({
        url: "wss://example.org/market",
        login: JSON.stringify({ login: await token() }),
      }),
      { quote: keyed(latest(price)) },
      {
        protocol: channels,
        close: (code) => (code === 4401 ? "refresh" : code === 4403 ? "refused" : "retry"),
      },
    ),
});
```

## Sharing a connection between tabs

Open the same app URL in two tabs in the same browser on HTTPS or localhost. In each tab, wrap the source in `tabs(source, { name })`. Use the same name for the same source and account within that browser storage partition. Use a nonsecret account identifier, not a token. End the old client before switching accounts. Change the name if the events or their meaning change.

The sharing name groups tabs. It does not authenticate the socket. Have your server authenticate the upgrade, for example with your app's session cookie on a same-origin WebSocket. Call `sharedPrices(undefined, account, endpoint)` and subscribe with `desk.events.market.quote("NOVA").on(console.log)` on the returned `desk`. When the server receives `{"join":"quote","key":"NOVA","id":7}`, it replies with `{"type":"joined","id":7}` using the actual join id. A quote is `{"event":"quote","key":"NOVA","data":17}`.

Web Locks choose one owner and BroadcastChannel carries raw input that supports structured cloning. Each tab decodes for its own listeners. Other scripts on the same origin in that partition can read and send messages, so the name is not an access control boundary. Local and test emitters cannot be shared. If either Web Locks or BroadcastChannel is missing, each tab connects directly.

When the owner closes, freezes or stops answering, another listening tab can take over and rejoin. The old connection can overlap the new one until it closes. A retained value stays stale until a complete value arrives or ordered recovery proves it current.

Each tab can show the state of the shared connection with `live.status.market`. After a failure they all read `waiting` and the same `retryAt`.

The price decoder rejects malformed input. The optional predicate passed to [latest](api.md#latest) decides whether a decoded value is complete, not whether to deliver it.

[examples/recipes/tabs.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/tabs.ts)

```ts
import { createClient, keyed, latest, type Session } from "eventradio";
import { tabs } from "eventradio/tabs";
import { channels, webSocket } from "eventradio/websocket";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new TypeError("market.quote: Send a finite number as data.");
  return raw;
}

/** Call this in each tab. End the previous login before sharing a feed for another account.
 * Use a nonsecret account identifier. Other scripts on the same origin can read the feed.
 * @example
 * const first = sharedPrices(undefined, "account-42", "wss://example.org/prices");
 * first.events.market.quote("NOVA").on(console.log);
 * const second = sharedPrices(first, "account-81", "wss://example.org/prices");
 * second.end();
 */
export function sharedPrices(previous: Session | undefined, account: string, endpoint: string) {
  previous?.end();
  const prices = webSocket(endpoint, { quote: keyed(latest(price)) }, { protocol: channels });
  const market = tabs(prices, { name: `prices:${account}` });
  return createClient({ market });
}
```

## React Native

For an Expo app, use `import { fetch } from "expo/fetch"` in the app and pass that function as the first argument of `alerts(fetch, token)` above. [Expo's streaming example](https://docs.expo.dev/versions/latest/sdk/expo/) shows how it reads bytes before the response ends. eventradio uses the same reader. It requires an explicit [streaming fetch](api.md#streamfetch) on React Native. The recipe sets `asciiIds: true` so a non-ASCII id is reported and cleared before the next request.

React Native has no browser Web Workers or Web Locks. Use the adapter directly instead of `fromWorker`. If you use `tabs` in shared code, it returns the original source on React Native.

The tests use a stream in place of the mobile network. We have not tested on a physical phone. Check that your device receives the first event while the server keeps the response open.

## Returning to the app

Pass the lifecycle when you create the client, before any screen can subscribe. In a browser, import `page` from `eventradio/resume` and use `createClient(sources, { lifecycle: page })`. Hiding the tab keeps connections open. A freeze or `pagehide` pauses them. Use `page({ pauseAfterMs: 30000 })` for a thirty second grace period in a hidden tab, or zero to pause immediately.

On React Native, `native(AppState)` waits for the first `active` state. A brief `inactive` state does not disconnect the app. Entering the background pauses it by default. To wait fifteen seconds instead and listen for the network to return, use `createClient(sources, { lifecycle: phone(AppState, NetInfo) })`.

[examples/recipes/resume.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/resume.ts)

```ts
import type { Stop } from "eventradio";
import { native, type NativeState } from "eventradio/resume";

type Network = {
  /** Listen for the current connection and later changes. */
  readonly addEventListener: (
    read: (state: {
      /** A missing reading is not a network return. */
      readonly isConnected: boolean | null;
    }) => void,
  ) => Stop;
};

/** Pass AppState and the default export of @react-native-community/netinfo.
 * @example
 * import { createClient } from "eventradio";
 * declare const AppState: NativeState;
 * declare const NetInfo: Network;
 * const live = createClient({}, { lifecycle: phone(AppState, NetInfo) });
 * live.end();
 */
export function phone(AppState: NativeState, NetInfo: Network) {
  return native(AppState, {
    pauseAfterMs: 15000,
    onOnline(wake) {
      let offline = false;
      return NetInfo.addEventListener(({ isConnected }) => {
        if (isConnected === null) return;
        if (offline && isConnected) wake();
        offline = !isConnected;
      });
    },
  });
}
```

A return checks deadlines and can shorten a local retry delay. It cannot undo `live.pause()` or shorten a [minimum wait](architecture.md#retries-and-minimum-waits). The client caps `retry:` at five minutes and `Retry-After` at 24 hours. Use `live.resume()` to lift a manual pause. Set `silenceMs` or a heartbeat if a quiet connection after sleep could mean the server is gone.

## Retrying after a network return

Set `retryOnReturn: true` on an owned source when it often stays in a long backoff after an outage. A network return can already skip the local wait. If the source has been failing, this option gives it one shorter retry when the next opening fails with a retry or timeout before it is ready. An opening already in progress can also use it. The shorter delay uses the first retry window. It does not reset the failure count or the usual backoff. The ordinary retry or a wake that skips its wait replaces an unfinished extra opening. The option is off by default and can shorten at most one retry per `retryMaxMs` for that source.

With `page`, an `online` event after `offline` counts while the page is visible and not suspended. With `native`, call the `onOnline` wake function on the same transition while active. Focus or foreground alone is not a network return. A return does not lift a pause, shorten a server minimum, reopen a refused source or change the cadence of successful polls. A borrowed socket keeps its owner's retry policy.

If your app pauses offline, lift that pause before calling `wake`, or do both in the same handler in that order. The example uses the lifecycle's own `pause` and `resume`. If your app called `live.pause()`, call `live.resume()` for that pause instead, then call the lifecycle's `wake`. A plain `live.resume()` checks deadlines but does not skip the local wait. Do not lift a different pause just because the network returned.

[examples/recipes/network-return.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/network-return.ts)

```ts
import type { Lifecycle, Stop } from "eventradio";

/** Pause while this network monitor reports offline. Wake only on a known return.
 * @example
 * import { createClient } from "eventradio";
 * import { webSocket } from "eventradio/websocket";
 * declare const monitor: Parameters<typeof resumeWhenOnline>[0];
 * const prices = webSocket("wss://prices.example/feed", { price: Number }, { retryOnReturn: true });
 * const live = createClient({ prices }, { lifecycle: resumeWhenOnline(monitor) });
 */
export function resumeWhenOnline(
  listen: (read: (online: boolean | null) => void) => Stop,
): Lifecycle {
  return ({ pause, resume, wake }) => {
    let online = true;
    return listen((next) => {
      if (next === null || next === online) return;
      online = next;
      if (!online) pause();
      else {
        resume();
        wake();
      }
    });
  };
}
```

## A clock for local checks

Use the default wall clock when a source compares server dates or must count time while the device sleeps. For elapsed checks in one live session, you can anchor a clock to `Date.now()` once and add the elapsed time from `performance.now()`. A wall clock correction then does not change the local age of a value. Pass it as `{ clock: localClock() }` to `createClient`.

This clock keeps fractional milliseconds and rounds up only for the timer. Its timestamps can drift from real wall time. Do not use it for HTTP-date `Retry-After`, token expiry or dates shared with another process. Some hosts stop counting elapsed time during system sleep. Keep the default when that time must count. Do not mix readings from different clocks when you compute an age.

[examples/recipes/local-clock.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/local-clock.ts)

```ts
import type { Clock } from "eventradio";

/** Keep local elapsed checks steady when the wall clock changes.
 * @example
 * import { createClient } from "eventradio";
 * const live = createClient({}, { clock: localClock() });
 */
export function localClock(read = () => performance.now()): Clock {
  const start = read();
  const wall = Date.now();
  return {
    now: () => wall + (read() - start),
    random: Math.random,
    after(ms, run) {
      let timer: ReturnType<typeof setTimeout>;
      // Wait through every part of a delay that cannot fit in one host timer.
      function arm(left: number) {
        const part = Math.min(left, 2 ** 31 - 1);
        timer = setTimeout(() => {
          if (left > part) arm(left - part);
          else run();
        }, part);
      }
      arm(Math.ceil(ms));
      return () => clearTimeout(timer);
    },
  };
}
```

## Push hints

Let a push ask for a refresh. It can arrive late, twice or not at all. Give the server a new opaque `audience` on each login and use one stable `id` per operation. For example, send `{"audience":"login_7","id":"D7"}`. Each identifier takes 1 to 128 ASCII letters, digits, underscores or hyphens. Keep both safe to share with every window on this origin. Do not send private data.

Call `watchActivity` in the page. Only this login's hints get through. Other fields are ignored. Use `check(id, signal)` to look up the operation. Pass the signal to the request and check `signal.aborted` after awaiting it, before updating the screen. Stop before changing accounts. This blocks new hints and aborts the signal, but a lookup already in progress can still finish. For another push provider, replace `serviceWorker` with a function that subscribes, passes the notification data to `receive` and returns its cleanup.

[examples/recipes/push.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/push.ts)

```ts
import { createClient } from "eventradio";
import { push, serviceWorker } from "eventradio/push";
import { page } from "eventradio/resume";

/** Listen for this login in a page. Stop before switching accounts.
 * @example
 * declare function lookup(id: string, signal: AbortSignal): Promise<string>;
 * const stop = watchActivity("login_7", async (id, signal) => {
 *   const activity = await lookup(id, signal);
 *   if (!signal.aborted) console.log(activity);
 * });
 * stop();
 */
export function watchActivity(
  audience: string,
  check: (id: string, signal: AbortSignal) => unknown,
) {
  const alerts = push(serviceWorker, { audience });
  const live = createClient({ alerts }, { lifecycle: page });
  live.events.alerts.hint.on(({ id }) => check(id, live.signal));
  return live.end;
}
```

The `hint` channel ignores recent repeats in this session. It never makes data current or moves a cursor. Fetch fresh state on return even if no push arrives. To show an alert only once across tabs or restarts, claim the operation in shared storage first.

## In the service worker

Your app handles permission, worker registration and push subscriptions. Call `notify(event, clients, registration)` synchronously in your worker's `push` listener. `handlePush` calls `event.waitUntil` for the whole task. Show a visible notification when `needsNotification` is true, even with an open page. Missing, malformed or oversized data gives the callback `undefined` instead of a hint.

[examples/recipes/push-worker.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/push-worker.ts)

```ts
import { forwardPush, handlePush, type PushClients, type PushInput } from "eventradio/push/worker";

/** Call this in the push listener of the app's service worker.
 * @example
 * declare const clients: PushClients;
 * declare const registration: ServiceWorkerRegistration;
 * const onPush = (event: PushInput) => notify(event, clients, registration);
 */
export function notify(
  event: PushInput,
  clients: PushClients,
  registration: ServiceWorkerRegistration,
) {
  handlePush(event, async (hint, needsNotification) => {
    if (needsNotification) await registration.showNotification("New activity");
    if (hint) await forwardPush(clients, hint);
  });
}
```

`forwardPush` sends only the two identifiers to every window on this origin, including pages the worker does not yet control. The worker needs no list of logins. The page checks the sender and origin. On a first visit without a controller, it checks the active worker registered for that page.

## Framework bindings

Use an existing framework app and start the [quick-start server](../README.md#quick-start). The server sends a full count as `{"event":"unread","data":3}`. In your parent, call `createInbox("ws://127.0.0.1:3000")` once per login and pass the client as `live`. Keep any private client local to its server request. The header and menu share one subscription. Removing one reader leaves the other listening.

- The value reader shows the newest value, not a list of events. Use the event binding to receive every delivered event, including equal values. It does not replay the last event when it attaches.
- Pass `channel.status` or `live.status.mail` to the status reader. Watching status alone never subscribes to events or opens a connection.
- Pass a different channel to switch subscriptions. Pass `null` or `undefined` to stop listening and read an undefined value. If you supplied a selector, it receives `undefined` and can return a fallback. Pass an absent status store to read no status.
- Server rendering opens no connection. The value starts as undefined and a supplied eventradio status store starts idle. These placeholders also apply to the first hydration render, except that Angular switches to live reads at its next browser render callback, which need not wait for hydration to finish. A Svelte readable that holds an eventradio status store starts with undefined and supplies its first status on mount.
- On sign-out, call `oldLive.end()` and remove the inbox from your parent. On account switch, call `oldLive.end()` before passing a new client to the inbox. The examples require a `live` prop. If you keep a badge mounted without a client, pass an optional channel and its optional status store to the bindings directly.
- To sample only the display, call `useValue(channel, { everyMs: 200 })`. With a selector, pass the options last: `useValue(channel, n => n?.toFixed(2), { everyMs: 200 })`. Event handlers still receive every event. The status describes the latest channel value. `freshness === "current"` does not mean the displayed sample is the latest value.
- Keep selectors and sampling options separate. A function in the second argument is always a selector, even if it has an `everyMs` property. If a conditional returns either that function or an options object, TypeScript can infer only the options and give you the wrong result type.

### Sharing a client in React

Use React 18 or newer. Import `useEvent`, `useStatus` and `useValue` from `eventradio/react`. Pass the channel or status store for the current render. For example, set `const unread = live?.events.mail.unread` and read it with `useValue(unread)` and `useStatus(unread?.status)`. The hooks also accept `null` and `undefined`. They clear when the login ends.

In your parent, import `Inbox` and `createInbox` from `./inbox` and return `<Inbox live={live} />` when the client is present.

[examples/recipes/inbox.tsx](https://github.com/avhn/eventradio/blob/main/examples/recipes/inbox.tsx)

```tsx
"use client";
import { createClient, latest, type Channel } from "eventradio";
import { useStatus, useValue } from "eventradio/react";
import { webSocket } from "eventradio/websocket";

function count(raw: unknown) {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
    throw new Error("mail.unread: Send a nonnegative integer.");
  return raw;
}

/** Use the same decoder on the server's messages and in tests.
 * @example
 * const mail = webSocket("wss://inbox.example/live", inboxEvents);
 */
export const inboxEvents = { unread: latest(count) };

/** Make one client when the app starts. Pass it to each screen that needs it.
 * @example
 * const live = createInbox("wss://inbox.example/live");
 */
export function createInbox(url: string) {
  return createClient({ mail: webSocket(url, inboxEvents) });
}

function Badge({ unread }: { unread: Channel<number> }) {
  const value = useValue(unread);
  const { freshness } = useStatus(unread.status);
  return <span>{freshness === "current" ? `${value} unread` : freshness}</span>;
}

/** The header and the menu share a subscription.
 * @example
 * const view = <Inbox live={createInbox("wss://inbox.example/live")} />;
 */
export function Inbox({ live }: { live: ReturnType<typeof createInbox> }) {
  const { unread } = live.events.mail;
  return (
    <>
      <header>
        Inbox: <Badge unread={unread} />
      </header>
      <nav>
        Mail: <Badge unread={unread} />
      </nav>
    </>
  );
}
```

For a busy stream, [this component](https://github.com/avhn/eventradio/blob/main/examples/react.tsx) records each reading with `useEvent` and samples the display with `useValue`.

### Sharing a client in Vue

Use Vue 3.3 or newer. Import `useEvent`, `useStatus` and `useValue` from `eventradio/vue`. Call them in `setup()` or `<script setup>`. Pass a channel, a ref or a getter. Both readers return readonly shallow refs. Read `.value` in script. A component listens after mount and stops when `KeepAlive` deactivates it. It listens again on activation. Outside a component, call the bindings in `scope.run()` and call `scope.stop()` to release them.

In your parent's script, use `import Inbox, { createInbox } from "./Inbox.vue"`. In its template, render `<Inbox v-if="live" :live="live" />`.

[examples/recipes/Inbox.vue](https://github.com/avhn/eventradio/blob/main/examples/recipes/Inbox.vue)

```vue
<script lang="ts">
import { createClient, latest } from "eventradio";
import { webSocket } from "eventradio/websocket";

/** Use the same decoder for live messages and tests.
 * @example
 * const mail = webSocket("wss://inbox.example/live", inboxEvents);
 */
export const inboxEvents = {
  unread: latest((raw) => {
    if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
      throw new Error("mail.unread: Send a nonnegative integer.");
    return raw;
  }),
};

/** Create one client per login and pass it to the inbox as the live prop.
 * @example
 * const live = createInbox("wss://inbox.example/live");
 */
export function createInbox(url: string) {
  return createClient({ mail: webSocket(url, inboxEvents) });
}
</script>

<script setup lang="ts">
import { computed } from "vue";
import { useStatus, useValue } from "eventradio/vue";

const props = defineProps<{ live: ReturnType<typeof createInbox> }>();

function useBadge() {
  const unread = () => props.live.events.mail.unread;
  const count = useValue(unread);
  const status = useStatus(() => unread().status);
  return computed(() => {
    const { freshness } = status.value;
    return freshness === "current" ? `${count.value} unread` : freshness;
  });
}

const header = useBadge();
const menu = useBadge();
</script>

<template>
  <header>
    Inbox: <span>{{ header }}</span>
  </header>
  <nav>
    Mail: <span>{{ menu }}</span>
  </nav>
</template>
```

### Sharing a client in Svelte

Use Svelte 4 or Svelte 5.60.2 or newer in Svelte 5. Import `useEvent`, `useStatus` and `useValue` from `eventradio/svelte` and call them during component initialization. Both readers expose `subscribe`, so `$value` works in either version. In Svelte 5, `.current` also works in reactive expressions.

For this Svelte 5 example, import `Inbox` and `createInbox` from `./Inbox.svelte` in the parent's script. Render `<Inbox {live} />` inside an `{#if live}` block. The getters follow the current channel and its eventradio status store.

[examples/recipes/Inbox.svelte](https://github.com/avhn/eventradio/blob/main/examples/recipes/Inbox.svelte)

```svelte
<script module lang="ts">
  import { createClient, latest } from "eventradio";
  import { webSocket } from "eventradio/websocket";

  function count(raw: unknown) {
    if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
      throw new Error("mail.unread: Send a nonnegative integer.");
    return raw;
  }

  /** Use the same decoder for the server's messages and the test source.
   * @example
   * const mail = webSocket("wss://inbox.example/live", inboxEvents);
   */
  export const inboxEvents = { unread: latest(count) };

  /** Create the client once per login and pass it to the inbox.
   * @example
   * const live = createInbox("wss://inbox.example/live");
   */
  export function createInbox(url: string) {
    return createClient({ mail: webSocket(url, inboxEvents) });
  }
</script>

<script lang="ts">
  import { useStatus, useValue } from "eventradio/svelte";

  let { live }: { live: ReturnType<typeof createInbox> } = $props();
  const unread = () => live.events.mail.unread;
  const header = useValue(unread);
  const menu = useValue(unread);
  const health = useStatus(() => unread().status);
</script>

{#snippet badge(value: number | undefined)}
  <span>
    {value !== undefined && health.current.freshness === "current"
      ? `${value} unread`
      : health.current.freshness}
  </span>
{/snippet}

<header>Inbox: {@render badge(header.current)}</header>
<nav>Mail: {@render badge(menu.current)}</nav>
```

For Svelte 4, put the channel in a Svelte store. In the parent, create the client with the `createInbox` function above in a plain TypeScript module. Import `writable` from `svelte/store` and `Inbox4` from `./Inbox4.svelte`. Create `const unread = writable(live.events.mail.unread)` and render `<Inbox4 {unread} />`. After ending the old login, call `unread.set(newLive.events.mail.unread)` to switch channels. Here the derived Svelte readable holds `channel.status`, the eventradio status store.

[examples/recipes/Inbox4.svelte](https://github.com/avhn/eventradio/blob/main/examples/recipes/Inbox4.svelte)

```svelte
<script>
  import { useStatus, useValue } from "eventradio/svelte";
  import { derived } from "svelte/store";

  /** @type {import('svelte/store').Readable<import('eventradio').Channel<number> | undefined>} */
  export let unread;
  const status = useStatus(derived(unread, (channel) => channel?.status));
  const value = useValue(unread);
</script>

<p>{$status?.freshness === "current" ? `${$value} unread` : ($status?.freshness ?? "unknown")}</p>
```

### Sharing a client in Solid

Use Solid 1 or 2. Import `createEvent`, `createStatus` and `createValue` from `eventradio/solid`. Call them in a component or inside `createRoot`. Pass a channel or an accessor. Call the returned accessors to read the value or status.

Use an existing Solid app with the JSX compiler for your Solid version. The JSX import pragma does not compile the template on its own. This Solid 2 example uses `@solidjs/web` as a separate app dependency for JSX and rendering. For Solid 1, use the Solid 1 compiler setup, `solid-js` as the JSX import source and `solid-js/web` for rendering. The eventradio imports stay the same.

In your parent, import `Inbox` and `createInbox` from `./solid-inbox` and render `<Inbox live={live} />` for the current login.

[examples/recipes/solid-inbox.tsx](https://github.com/avhn/eventradio/blob/main/examples/recipes/solid-inbox.tsx)

```tsx
/** @jsxImportSource @solidjs/web */
import { createClient, latest, type Channel } from "eventradio";
import { createStatus, createValue } from "eventradio/solid";
import { webSocket } from "eventradio/websocket";

function count(raw: unknown) {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
    throw new Error("mail.unread: Send a nonnegative integer.");
  return raw;
}

/** Use the same decoder for the server's messages and for tests.
 * @example
 * const mail = webSocket("wss://inbox.example/live", inboxEvents);
 */
export const inboxEvents = { unread: latest(count) };

/** Make one client per login. End the old client before switching accounts.
 * @example
 * const live = createInbox("wss://inbox.example/live");
 */
export function createInbox(url: string) {
  return createClient({ mail: webSocket(url, inboxEvents) });
}

function Badge(props: { readonly unread: Channel<number> }) {
  const value = createValue(() => props.unread);
  const health = createStatus(() => props.unread.status);
  return <span>{health().freshness === "current" ? `${value()} unread` : health().freshness}</span>;
}

/** The header and the menu share a subscription, even when the client changes.
 * @example
 * const view = <Inbox live={createInbox("wss://inbox.example/live")} />;
 */
export function Inbox(props: { readonly live: ReturnType<typeof createInbox> }) {
  return (
    <>
      <header>
        Inbox: <Badge unread={props.live.events.mail.unread} />
      </header>
      <nav>
        Mail: <Badge unread={props.live.events.mail.unread} />
      </nav>
    </>
  );
}
```

### Sharing a client in Angular

Use Angular 17 or newer. Import `injectEvent`, `injectStatus` and `injectValue` from `eventradio/angular`. Pass a channel or a signal. Call these functions in a component field initializer or constructor, or pass `{ injector }` to release the subscription when that injector is destroyed. The readers return readonly signals. Subscriptions attach at Angular's next browser render callback, not when the component finishes hydration.

The `eventsOf` helper uses RxJS to expose every event as an `Observable`. Keep `rxjs` in your app dependencies if you use this helper. The eventradio bindings do not import RxJS.

[examples/recipes/angular.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/angular.ts)

```ts
import { ChangeDetectionStrategy, Component, computed, signal } from "@angular/core";
import { createClient, latest, type Channel } from "eventradio";
import { injectStatus, injectValue } from "eventradio/angular";
import { webSocket } from "eventradio/websocket";
import { Observable } from "rxjs";

function count(raw: unknown) {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
    throw new Error("mail.unread: Send a nonnegative integer.");
  return raw;
}

/** Check the same messages in the app and in tests.
 * @example
 * const mail = webSocket("wss://inbox.example/live", inboxEvents);
 */
export const inboxEvents = { unread: latest(count) };

/** Make one client for each login. End it when the user signs out.
 * @example
 * const live = createInbox("wss://inbox.example/live");
 */
export function createInbox(url: string) {
  return createClient({ mail: webSocket(url, inboxEvents) });
}

/** Use this stream for every event, including repeated counts. Unsubscribing stops the listener.
 * @example
 * const live = createInbox("wss://inbox.example/live");
 * const log = eventsOf(live.events.mail.unread).subscribe(console.log);
 * log.unsubscribe();
 * live.end();
 */
export function eventsOf<T, S>(channel: Channel<T, S>) {
  return new Observable<T>((subscriber) => channel.on((event) => subscriber.next(event)));
}

@Component({
  selector: "mail-badge",
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  inputs: [{ name: "unread", required: true }],
  template: `<span>{{
    health()?.freshness === "current" ? value() + " unread" : health()?.freshness
  }}</span>`,
})
class Badge {
  private readonly channel = signal<Channel<number> | undefined>(undefined);
  readonly value = injectValue(this.channel);
  readonly health = injectStatus(computed(() => this.channel()?.status));

  set unread(channel: Channel<number>) {
    this.channel.set(channel);
  }
}

/** The header and the menu share one subscription.
 * @example
 * const screen = { imports: [Inbox], template: '<mail-inbox [live]="live" />' };
 */
@Component({
  selector: "mail-inbox",
  standalone: true,
  imports: [Badge],
  changeDetection: ChangeDetectionStrategy.OnPush,
  inputs: [{ name: "live", required: true }],
  template: `
    <header>Inbox: <mail-badge [unread]="live.events.mail.unread" /></header>
    <nav>Mail: <mail-badge [unread]="live.events.mail.unread" /></nav>
  `,
})
export class Inbox {
  /** Supply the client for the current login. */
  live!: ReturnType<typeof createInbox>;
}
```

Use this parent in your app or bootstrap it with `bootstrapApplication(InboxPage)`. It imports the standalone inbox and binds `[live]`.

[examples/recipes/angular-inbox-parent.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/angular-inbox-parent.ts)

```ts
import { Component } from "@angular/core";
import { createInbox, Inbox } from "./angular.js";

/** Render the inbox in a parent for the current login.
 * @example
 * const screen = { imports: [InboxPage], template: "<inbox-page />" };
 */
@Component({
  selector: "inbox-page",
  standalone: true,
  imports: [Inbox],
  template: `<mail-inbox [live]="live" />`,
})
export class InboxPage {
  /** Use the local feed from the quick start. */
  readonly live = createInbox("ws://127.0.0.1:3000");
}
```

## Updating a query cache

Use this for a feed that sends complete values, like the count above. Pass your cache, the account name and `live.events.mail.unread` to `saveUnread`. Any object with the method shown here fits. The function returns a stop function. The cache only receives new events, so keep your initial query. If the server sends only a hint, [refetch the key](#refreshing-a-tanstack-query-key) instead.

[examples/recipes/cache.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/cache.ts)

```ts
import type { Channel } from "eventradio";

interface Cache {
  setQueryData(key: readonly ["unread", string], value: number): unknown;
}

/** Write complete counts under the key for this account. Return a way to stop.
 * @example
 * const follow = (cache: Cache, unread: Channel<number>) => saveUnread(cache, "lee", unread);
 */
export function saveUnread(cache: Cache, account: string, unread: Channel<number>) {
  return unread.on((count) => {
    if (unread.status.getSnapshot().freshness === "current")
      cache.setQueryData(["unread", account], count);
  });
}
```

Keep the account in the key. Remove private entries on logout. If a request is already in flight, prevent its older result from replacing a newer event. Ending the client cannot clear a separate cache.

## Refreshing a TanStack Query key

Pass a channel, your TanStack Query 5 client and a key to `refetch`. Keys match by prefix. In `watchOpenOrders`, `["orders", { status: "open" }]` matches every page of open orders, including `["orders", { status: "open", page: 2 }]`. Use plain JSON values, including nested objects, with Query's default hash.

Omit unused properties. Before matching a prefix, eventradio drops properties whose value is `undefined`. This can match more keys than a direct call to `invalidateQueries`. If TypeScript rejects an interface as a filter, use a fresh object: `["orders", { ...filter }]`.

`watchInbox` uses `exact: true` for just one key. Its `when` ignores revision 12 if the cache already holds 12 or higher. This filter applies only to events. A new `ready` number still asks for a refresh, even on the first quiet connection. So does a break in coverage.

The helper invalidates matches and asks Query to refetch eligible active queries. Static and disabled queries do not fetch on invalidation. A paused request may wait. An observer can still report `isStale: false`.

The first change starts a 25 ms batch. A random delay below 250 ms spreads requests from different clients. Set `batchMs` and `spreadMs` to change those delays. Use the same settings for every channel that refreshes the same key. While a refresh runs, further changes ask for only one more refresh.

If an event supplies the actual data, write it with `channel.on` instead. Here the app owns the list of recent messages. No request can overwrite that list with an older response.

[examples/recipes/query.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/query.ts)

```ts
import type { QueryClient } from "@tanstack/query-core";
import type { Channel } from "eventradio";
import { refetch } from "eventradio/query";

/** Invalidate every page keyed by ["orders", { status: "open", page }].
 * @example
 * const listen = (cache: QueryClient, change: Channel<number>) => watchOpenOrders(cache, change);
 */
export function watchOpenOrders(cache: QueryClient, change: Channel<number>) {
  return refetch(change, cache, ["orders", { status: "open" }]);
}

/** A revision is only a hint. Check the actual cached revision each time.
 * @example
 * const listen = (cache: QueryClient, notice: Channel<number>) => watchInbox(cache, "lee", notice);
 */
export function watchInbox(cache: QueryClient, account: string, notice: Channel<number>) {
  const key = ["inbox", account];
  return refetch(notice, cache, key, {
    exact: true,
    when: (revision) => revision > (cache.getQueryData<{ revision: number }>(key)?.revision ?? -1),
  });
}

/** Keep a separate, event-only key for the latest few messages. No request writes this key.
 * @example
 * const listen = (cache: QueryClient, line: Channel<string>) => recentMessages(cache, "lee", line);
 */
export function recentMessages(cache: QueryClient, account: string, line: Channel<string>) {
  return line.on((message) => {
    cache.setQueryData<string[]>(["recent", account], (old = []) => [message, ...old.slice(0, 4)]);
  });
}
```

Each function returns a stop function. Ending the session also stops them. Neither action can undo a fetch already running inside the cache. Give each login a private cache, or keep keys unique to the login and cancel the old requests when switching users.

## Timed reads with a query cache

Pick one owner for the read. If a query library owns it, use its polling and retry rules. Do not also run `poll` or a separate timer for the same key. After a transient failure, keep the next read scheduled. After a final refusal, stop both retries and timed reads. Disable other automatic refetches until the app can try again with new access. If the server asks you to wait, enforce that minimum on retries and on reads triggered by the timer, focus or reconnect.

If eventradio owns the read, use `poll` and let the query cache hold the results in a cache-only key. Do not give that key a query function, interval or other automatic refetch. A failed request or `{ failure: "retry" }` uses backoff and keeps reading. Return `{ failure: "refused" }` only for a final refusal under your server's contract. Watch `live.status.orders` to show that refusal rather than showing the cached value as current. Pass `Retry-After` through on success and retryable errors. `poll` respects it up to 24 hours and waits the longer of the server minimum and your next local delay. End the client and clear private cache entries when the login ends.

Stamp a result when it arrives, before validation, delivery or writing the cache. This example can stamp at the response headers because that is where the count arrives. For a body, stamp when you have the whole value. Put `receivedAt` beside the data and compute its age with the same clock. Do not use the time the request started, the cache's update time or the next screen render.

[examples/recipes/timed-orders.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/timed-orders.ts)

```ts
import type { QueryClient } from "@tanstack/query-core";
import { createClient, latest, type Options } from "eventradio";
import { poll } from "eventradio/poll";

/** Let poll run the reads. Put this count in a cache key with no query function.
 * The endpoint sends X-Open-Orders and uses 403 only for a final refusal.
 * @example
 * declare const cache: QueryClient;
 * const live = readOrderCount(cache, (signal) => fetch("/orders/count", { method: "HEAD", signal }));
 * live.end();
 */
export function readOrderCount(
  cache: QueryClient,
  load: (signal: AbortSignal) => Promise<Response>,
  options?: Options,
) {
  const orders = poll(
    async ({ signal, clock }) => {
      const response = await load(signal);
      const receivedAt = clock.now();
      const retryAfter = response.headers.get("Retry-After");
      if (response.status === 403) return { failure: "refused" };
      if (!response.ok) return { failure: "retry", retryAfter };
      return {
        nextMs: 5000,
        retryAfter,
        change: {
          event: "count",
          raw: { count: response.headers.get("X-Open-Orders"), receivedAt },
        },
      };
    },
    {
      count: latest((raw) => {
        if (
          !raw ||
          typeof raw !== "object" ||
          !("count" in raw) ||
          typeof raw.count !== "string" ||
          !/^\d+$/.test(raw.count) ||
          !Number.isSafeInteger(Number(raw.count)) ||
          !("receivedAt" in raw) ||
          typeof raw.receivedAt !== "number"
        )
          throw new TypeError("Send a nonnegative count and its arrival time.");
        return { count: Number(raw.count), receivedAt: raw.receivedAt };
      }),
    },
  );
  const live = createClient({ orders }, options);
  live.events.orders.count.on((sample) => cache.setQueryData(["timed-orders", "count"], sample));
  return live;
}
```

## Borrowing a store

Use `createClient({ sensor: sensor(device) })` with a store that has `getSnapshot` and `subscribe`. Listen to `live.events.sensor.update`. The source subscribes before it reads the first snapshot. It checks health again on notification, even if the value stays the same. Omit `current` if the device gives no evidence of freshness.

The first `update.value.subscribe(show)` can call `show` before it returns. Do not use the returned stop function in that first call. A later `update.on` listener gets no replay. [Subscribe, then read](api.md#store) `update.value.getSnapshot()` and read again on each notification.

To check or transform a snapshot, supply `decode`. The `current` function receives the decoded value. Put an inline `decode` before `current` for type inference. If `current` comes first, pass a separately typed decoder or annotate its input, for example `decode: (s: Reading) => s.level.toFixed()`. Typing only the parameter of `current` may not work.

[examples/recipes/store.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/store.ts)

```ts
import type { Store } from "eventradio";
import { fromStore } from "eventradio/store";

type Reading = {
  /** This is the last value reported by the device. */
  readonly level: number;
  /** The device clears this flag when it loses contact with the sensor. */
  readonly connected: boolean;
};

/** Keep the last level visible but stale while the sensor is offline.
 * @example
 * const borrow = (device: Store<Reading>) => sensor(device);
 */
export function sensor(device: Store<Reading>) {
  return fromStore(device, { current: (reading) => reading.connected });
}
```

Some stores have named events instead. This open order book reports health on `status` and data on `update`. Listen for both so that a connection failure makes the channel stale even when prices stand still. The owner keeps the book open after the session ends.

[examples/recipes/book.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/book.ts)

```ts
import type { Stop } from "eventradio";
import { fromStore } from "eventradio/store";

interface Book {
  /** Read the latest health and update count together. */
  getSnapshot(): { readonly status: { readonly state: string }; readonly updates: number };
  /** Listen for status even if no price has changed. */
  on(name: "update" | "status", notify: Stop): Stop;
}

/** Borrow an open order book. Its owner still starts, recovers and closes it.
 * @example
 * const watch = (book: Book) => bookFeed(book);
 */
export function bookFeed(book: Book) {
  return fromStore(book, {
    events: ["update", "status"],
    current: (snapshot) => snapshot.status.state === "live",
  });
}
```

## Testing a component

This test stands in for the same inbox server. It uses the real count decoder with `raw`. Dropping the connection has to hide both counts. Opening the next connection must leave them hidden until the server sends a new count, even if that count is zero. To run it in your project, install the test tools with `bun add -d happy-dom @testing-library/react @testing-library/dom`. Then run `bun test --environment=happy-dom`. Change the import of the inbox to your own path.

[tests/inbox.test.tsx](https://github.com/avhn/eventradio/blob/main/tests/inbox.test.tsx)

```tsx
import { expect, test } from "bun:test";
import { act, render } from "@testing-library/react";
import { createClient } from "eventradio";
import { fakeClock, testSource } from "eventradio/testing";
import { Inbox, inboxEvents } from "../examples/recipes/inbox.js";

test("both badges hide the old count until a new one arrives", () => {
  const clock = fakeClock([0]);
  const mail = testSource(inboxEvents);
  const errors: string[] = [];
  const live = createClient({ mail: mail.source }, { clock, onError: (p) => errors.push(p.code) });
  const view = render(<Inbox live={live} />);
  try {
    const first = mail.at(0);
    act(() => {
      first.open();
      mail.raw("unread", 3);
    });
    expect(first.joins).toHaveLength(1);
    expect(view.getAllByText("3 unread")).toHaveLength(2);
    act(first.down);
    expect(view.getAllByText("stale")).toHaveLength(2);
    act(() => {
      clock.advance(125);
      mail.at(1).open();
    });
    expect(view.getAllByText("stale")).toHaveLength(2);
    act(() => mail.raw("unread", 0));
    expect(view.getAllByText("0 unread")).toHaveLength(2);
    expect(errors).toEqual(["transport"]);
  } finally {
    view.unmount();
    live.end();
  }
  expect(clock.pending()).toBe(0);
});
```

The first random sample is zero, so the first retry takes 125 ms on the simulated clock. `advance` runs due tasks. To test a tab that slept through a deadline, move time with `jump` first and call `live.resume()` before running the timers.

## Tracing delivery

Call `recordPrices([21, 22])` to see the decisions behind two updates. The report contains the source and event names but neither price. Read the [debugging guide](debugging.md) to follow a channel through a reconnect.

[examples/recipes/trace.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/trace.ts)

```ts
import { createClient, latest } from "eventradio";
import { local } from "eventradio/local";
import { createRecorder } from "eventradio/trace";

/** Read the history of one subscription after closing the client.
 * @example
 * const history = recordPrices([21, 22]);
 * const accepted = history.rows.filter(row => row.code === "accept");
 */
export function recordPrices(prices: readonly number[]) {
  const recorder = createRecorder({ limits: { count: 100 } });
  const market = local({ price: latest(Number) });
  const client = createClient({ market: market.source }, { trace: recorder.trace });
  const stop = client.events.market.price.on(() => {});
  for (const price of prices) market.emit("price", price);
  stop();
  client.end();
  return recorder.read();
}
```

## Showing the panel

Call `showCounter(document.body)` in a page. The listener prints the count. The panel shows the decisions that led to it. Call the returned function to remove the panel and end the session. Use **Save report** for the next example. For an existing TanStack Devtools host, see [how to register the core plugin](api.md#panelplugin).

[examples/recipes/devtools.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/devtools.ts)

```ts
import { createClient, latest } from "eventradio";
import { mountPanel } from "eventradio/devtools";
import { local } from "eventradio/local";
import { createRecorder } from "eventradio/trace";

/** Show how a local counter reaches a listener without recording its value.
 * @example
 * const close = showCounter(document.body);
 * window.addEventListener("pagehide", close, { once: true });
 */
export function showCounter(host: HTMLElement) {
  const recorder = createRecorder();
  const desk = local({ unread: latest(Number) });
  const client = createClient({ desk: desk.source }, { trace: recorder.trace });
  client.events.desk.unread.on(console.log);
  desk.emit("unread", 3);
  const close = mountPanel(host, recorder);
  return () => {
    close();
    client.end();
  };
}
```

## Serving a trace

To inspect a saved report, run `npx eventradio mcp eventradio.json`. See [the client configuration and the complete summary request](debugging.md#share-a-report-over-mcp). The same request works with this in-memory recipe. To serve a report from memory instead, start this file as the server. Only protocol replies go to standard output.

[examples/recipes/mcp.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/mcp.ts)

```ts
import { createClient } from "eventradio";
import { local } from "eventradio/local";
import { serveTrace } from "eventradio/mcp";
import { createRecorder } from "eventradio/trace";

// Capture the decisions, not the payload, and end the session before serving the report.
const recorder = createRecorder();
const desk = local({ quote: Number });
const client = createClient({ desk: desk.source }, { trace: recorder.trace });
const stop = client.events.desk.quote.on(() => {});
desk.emit("quote", 42);
stop();
client.end();

const report = recorder.read();
await serveTrace(() => report);
```

## Repeating a failure

Use `record` for test inputs, not a trace of client decisions. The required `redact` function returns the event, optional key and data to keep as plain JSON. Use synthetic data. Return `undefined` to skip an input. The original listener still receives it. The recording keeps up to 512 inputs, 256 KiB and 60 seconds by default. The wrapper sees inputs routed to existing joins, including during `keepMs` after the last listener leaves. Subscribe to every channel you need. Zero evictions does not prove that every source event was captured.

`repeatPrices(7)` records two prices ten milliseconds apart and replaces the key with `demo`. Playback starts when the source first opens. Time continues through pauses, and reattaching skips rows whose times have passed. `replay(recording, events)` routes the stored data through your decoders. Without the event map, subscribe to `input` for the whole row. Playback reproduces input times, not connection changes.

Wrap the playback source with `faults`. Use the same [plan](api.md#faultplan), seed and inputs for each run. The log names the affected input and action. Here each price has a one in two chance of arriving twice. You can also drop, delay, reorder or corrupt an input, or cut the connection. Advance the client's fake clock to run the test.

[examples/recipes/recording.ts](https://github.com/avhn/eventradio/blob/main/examples/recipes/recording.ts)

```ts
import { createClient, keyed } from "eventradio";
import { fakeClock, faults, record, replay, testSource } from "eventradio/testing";

/** Keep prices but replace the room name. Run the recording again with the same fault seed.
 * @example
 * const { seen, log } = repeatPrices(7);
 */
export function repeatPrices(seed: number) {
  const events = { quote: keyed(Number) };
  const wire = testSource(events);
  const tape = record(wire.source, {
    redact({ event, data }) {
      if (typeof data === "number") return { event, key: "demo", data };
    },
  });
  const clock = fakeClock();
  const live = createClient({ prices: tape.source }, { clock });
  live.events.prices.quote("NOVA").on(() => {});
  wire.at(0).open();
  wire.raw("quote", ["NOVA"], 23);
  clock.advance(10);
  wire.raw("quote", ["NOVA"], 24);
  live.end();

  const saved = JSON.stringify(tape.read());
  const feed = replay(JSON.parse(saved), events);
  const trial = faults(feed, { seed, repeat: 0.5 });
  const time = fakeClock();
  const next = createClient({ prices: trial.source }, { clock: time });
  const seen: { ms: number; price: number }[] = [];
  next.events.prices.quote("demo").on((price) => seen.push({ ms: time.now(), price }));
  time.advance(10);
  next.end();
  return { seen, log: trial.read() };
}
```
