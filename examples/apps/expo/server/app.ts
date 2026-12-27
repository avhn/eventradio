import { createHub, type HubConnection } from "eventradio/server";
import type { ServerWebSocket } from "bun";
import { keptOrders, object, readOrder, readOrders, upsert, type Order } from "../src/wire";
import { catalog } from "./catalog";

type Published = { quote: number; order: Order };

const people = new Map([
  ["ada", "Ada Brandt"],
  ["ben", "Ben Okafor"],
]);
const demoPhrase = "demo";

interface Book {
  watch: string[];
  orders: Order[];
  /** The order accepted for each reference. Entries stay when the order leaves the list. */
  refs: Map<string, Order>;
}

interface Login {
  readonly account: string;
  readonly audience: string;
  readonly renewal: string;
  readonly access: Map<string, number>;
}

interface Peer {
  connection?: HubConnection;
  login?: Login;
  expiry?: ReturnType<typeof setTimeout>;
}

export interface ServerOptions {
  readonly port?: number;
  readonly host?: string;
  /** How long an access token lasts, in milliseconds. */
  readonly accessMs?: number;
  /** Move prices and fill orders this often. Zero leaves both to advance(). */
  readonly tickMs?: number;
  readonly now?: () => number;
}

/** A market with invented data, kept in memory. It is for trying the app, not for production. */
export function startServer(options: ServerOptions = {}) {
  const { port = 8787, host = "127.0.0.1", accessMs = 120000, tickMs = 1000 } = options;
  const now = options.now ?? Date.now;
  const books = new Map<string, Book>();
  const logins = new Map<string, Login>();
  const sockets = new Set<ServerWebSocket<Peer>>();
  const prices = new Map(catalog.map(({ symbol, price }) => [symbol, price]));
  let step = 0;

  const hub = createHub<Published, string>({
    authorize: (account, event, key) =>
      event === "quote" ? prices.has(key ?? "") : event === "order" && key === account,
    history: {
      epoch: now(),
      count: 32,
      channels: 2048,
      initial: [],
      reduce: (state, data, event) =>
        event === "order" ? upsert(readOrders(state), readOrder(data)) : data,
    },
    limits: { channels: 512, commandsPerSecond: 2048 },
  });

  function book(account: string): Book {
    let known = books.get(account);
    if (!known) books.set(account, (known = { watch: [], orders: [], refs: new Map() }));
    return known;
  }

  function issue(login: Login) {
    const access = crypto.randomUUID();
    login.access.set(access, now() + accessMs);
    return access;
  }

  function findAccess(value: string) {
    for (const login of logins.values()) {
      const until = login.access.get(value);
      if (until !== undefined && until > now()) return { login, until };
    }
  }

  function closeSockets(of: Login, code: number) {
    for (const socket of sockets) if (socket.data.login === of) socket.close(code);
  }

  async function placeOrder(account: string, raw: unknown) {
    if (
      !object(raw) ||
      typeof raw.ref !== "string" ||
      typeof raw.symbol !== "string" ||
      !prices.has(raw.symbol) ||
      (raw.side !== "buy" && raw.side !== "sell") ||
      !Number.isSafeInteger(raw.quantity) ||
      Number(raw.quantity) < 1 ||
      Number(raw.quantity) > 10000
    )
      return;
    const { ref, symbol, side, quantity } = raw;
    const { orders, refs } = book(account);
    // A repeated request after a lost answer returns the first order.
    const first = refs.get(ref);
    if (first) return orders.find((order) => order.id === first.id) ?? first;
    const order: Order = {
      id: `${account}-${refs.size + 1}`,
      symbol,
      side,
      quantity: Number(quantity),
      filled: 0,
    };
    refs.set(ref, order);
    orders.unshift(order);
    orders.splice(keptOrders);
    await hub.publish("order", account, order);
    return order;
  }

  /** Move every price once and fill a quarter of each open order. */
  async function advance() {
    step++;
    const writes: Promise<void>[] = [];
    let index = 0;
    for (const [symbol, price] of prices) {
      const moved = Math.max(1, price + (((step * 7 + index++) % 11) - 5) / 20);
      const next = Math.round(moved * 100) / 100;
      prices.set(symbol, next);
      writes.push(hub.publish("quote", symbol, next));
    }
    for (const [account, { orders }] of books) {
      orders.forEach((order, at) => {
        if (order.filled >= order.quantity) return;
        const part = Math.ceil(order.quantity / 4);
        const next = { ...order, filled: Math.min(order.quantity, order.filled + part) };
        orders[at] = next;
        writes.push(hub.publish("order", account, next));
      });
    }
    await Promise.all(writes);
  }

  function cors(request: Request): Record<string, string> {
    const origin = request.headers.get("origin") ?? "";
    // Only pages served by a development server on this computer may call from a browser.
    if (!/^http:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/.test(origin)) return {};
    return {
      "Access-Control-Allow-Origin": origin,
      "Access-Control-Allow-Headers": "authorization, content-type",
      "Access-Control-Allow-Methods": "GET, POST, PUT",
      Vary: "Origin",
    };
  }

  async function body(request: Request): Promise<Record<string, unknown>> {
    try {
      const value: unknown = await request.json();
      return object(value) ? value : {};
    } catch {
      return {};
    }
  }

  const status = (code: number) => new Response(null, { status: code });

  async function signIn(request: Request) {
    const input = await body(request);
    const account = String(input.name).trim().toLowerCase();
    const name = people.get(account);
    if (!name || input.password !== demoPhrase) return status(401);
    const login: Login = {
      account,
      audience: crypto.randomUUID(),
      renewal: crypto.randomUUID(),
      access: new Map(),
    };
    logins.set(login.renewal, login);
    return Response.json({
      account: { id: account, name },
      audience: login.audience,
      refresh: login.renewal,
      access: issue(login),
    });
  }

  /** Controls for trying failures from the app. */
  function demo(action: string, login: Login) {
    if (action === "end") logins.delete(login.renewal);
    if (action === "end" || action === "expire") login.access.clear();
    closeSockets(login, action === "drop" ? 1012 : 4401);
    return status(204);
  }

  async function route(request: Request): Promise<Response> {
    const { pathname } = new URL(request.url);
    const posted = request.method === "POST";

    if (pathname === "/login" && posted) return signIn(request);
    if (pathname === "/refresh" && posted) {
      const login = logins.get(String((await body(request)).refresh));
      return login ? Response.json({ access: issue(login) }) : status(401);
    }
    if (pathname === "/logout" && posted) {
      const renewal = String((await body(request)).refresh);
      const login = logins.get(renewal);
      logins.delete(renewal);
      if (login) closeSockets(login, 4401);
      return status(204);
    }

    const bearer = request.headers.get("authorization")?.replace("Bearer ", "") ?? "";
    const found = findAccess(bearer);
    if (!found) return status(401);
    const { login } = found;
    const mine = book(login.account);

    if (pathname === "/history") return hub.respond(request, login.account);
    if (pathname === "/instruments")
      return Response.json(
        catalog.map((item) => ({ ...item, price: prices.get(item.symbol) ?? item.price })),
      );
    if (pathname === "/watch") {
      if (request.method === "PUT") {
        const { symbols } = await body(request);
        if (!Array.isArray(symbols)) return status(400);
        mine.watch = symbols.filter(
          (symbol: unknown): symbol is string => typeof symbol === "string" && prices.has(symbol),
        );
      }
      return Response.json(mine.watch);
    }
    if (pathname === "/orders" && posted) {
      const order = await placeOrder(login.account, await body(request));
      return order ? Response.json(order) : status(400);
    }
    if (pathname.startsWith("/orders/")) {
      const order = mine.orders.find((known) => `/orders/${known.id}` === pathname);
      return order ? Response.json(order) : status(404);
    }
    const action = /^\/demo\/(drop|expire|end)$/.exec(pathname)?.[1];
    return action && posted ? demo(action, login) : status(404);
  }

  function authenticate(socket: ServerWebSocket<Peer>, frame: unknown) {
    let found: ReturnType<typeof findAccess>;
    try {
      const value: unknown = JSON.parse(String(frame));
      if (object(value) && value.type === "login") found = findAccess(String(value.token));
    } catch {
      // Anything but a login closes the socket below.
    }
    if (!found) return socket.close(4401);
    socket.data.login = found.login;
    socket.data.expiry = setTimeout(() => socket.close(4401), found.until - now());
    socket.data.connection = hub.open(socket, found.login.account);
    socket.send(JSON.stringify({ type: "ready" }));
  }

  const server = Bun.serve<Peer>({
    port,
    hostname: host,
    async fetch(request, self) {
      if (new URL(request.url).pathname === "/feed")
        return self.upgrade(request, { data: {} }) ? undefined : status(400);
      const headers = cors(request);
      if (request.method === "OPTIONS") return new Response(null, { status: 204, headers });
      const response = await route(request);
      for (const [name, value] of Object.entries(headers)) response.headers.set(name, value);
      return response;
    },
    websocket: {
      maxPayloadLength: 4096,
      open: (socket) => void sockets.add(socket),
      message(socket, frame) {
        if (socket.data.connection) socket.data.connection.message(frame);
        else authenticate(socket, frame);
      },
      close(socket) {
        sockets.delete(socket);
        clearTimeout(socket.data.expiry);
        socket.data.connection?.close();
      },
    },
  });
  const timer = tickMs ? setInterval(() => void advance(), tickMs) : undefined;

  return {
    url: `http://${host === "0.0.0.0" ? "127.0.0.1" : host}:${server.port}`,
    advance,
    async stop() {
      clearInterval(timer);
      await server.stop(true);
    },
  };
}
