import { createHub, type HubConnection } from "eventradio/server";
import type { BoardEvents } from "../shared/events.js";
import { rushCents, stages, type Account, type Login, type Order } from "../shared/model.js";

const accounts: readonly Account[] = [
  { id: "noor", name: "Noor Halvorsen", depot: "north" },
  { id: "tomas", name: "Tomas Iribe", depot: "south" },
];
// One open word for both invented accounts. A real service checks real credentials.
export const demoWord = "depot-demo";
const customers = ["Harbour Bakery", "Fern and Flint", "Kite Street Cafe", "Lumen Books"];

interface Session {
  readonly account: Account;
  access: string;
  until: number;
}

interface Peer {
  session?: string;
  hub?: HubConnection;
  expiry?: ReturnType<typeof setTimeout>;
}

function seed(prefix: string): Order[] {
  return customers.slice(0, 3).map((customer, i) => ({
    id: `${prefix}-${1040 + i}`,
    customer,
    items: i + 2,
    stage: stages[i]!,
    rush: false,
  }));
}

// An invented depot service that keeps everything in memory.
export async function startServer({
  port = 0,
  accessMs = 5 * 60_000,
  simulate = false,
}: { port?: number; accessMs?: number; simulate?: boolean } = {}) {
  const sessions = new Map<string, Session>();
  // Which session an access token belongs to. Looked up by key, never compared one by one.
  const tokens = new Map<string, string>();
  const sockets = new Set<Bun.ServerWebSocket<Peer>>();
  const orders: Record<string, Order[]> = { north: seed("N"), south: seed("S") };
  const rush: Record<string, boolean> = { north: false, south: false };
  const budget: Record<string, number> = { north: 24_000, south: 9_600 };
  let outageUntil = 0;
  let serial = 1100;

  const hub = createHub<BoardEvents, Account>({
    authorize: (account, event, key) =>
      (event === "order.changed" || event === "rush" || event === "budget") &&
      key === account.depot,
    history: {
      // A restart loses the log, so it has to start a greater epoch.
      epoch: Date.now(),
      count: 64,
      reduce: (state, data, event) =>
        event === "budget" ? Number(state ?? 0) + (data as { cents: number }).cents : data,
    },
  });
  for (const depot of Object.keys(orders)) {
    await hub.publish("budget", depot, { cents: budget[depot]! });
    await hub.publish("rush", depot, { on: rush[depot]! });
  }

  async function spend(depot: string, cents: number) {
    budget[depot] = budget[depot]! + cents;
    await hub.publish("budget", depot, { cents });
  }
  async function change(depot: string, order: Order) {
    const list = orders[depot]!;
    const at = list.findIndex((other) => other.id === order.id);
    if (at < 0) list.push(order);
    else list[at] = order;
    // Keep the demo list short.
    while (list.length > 8) list.shift();
    await hub.publish("order.changed", depot, { order: order.id });
  }
  const arrive = (depot: string) =>
    change(depot, {
      id: `${depot[0]!.toUpperCase()}-${++serial}`,
      customer: customers[serial % customers.length]!,
      items: (serial % 5) + 1,
      stage: "new",
      rush: false,
    });

  // Without a session this cuts every line.
  function drop(session: string | undefined, code: number) {
    for (const socket of sockets) {
      if (session === undefined || socket.data.session === session) socket.close(code);
    }
  }

  function signedIn(access: unknown) {
    const refresh = tokens.get(String(access));
    const session = refresh === undefined ? undefined : sessions.get(refresh);
    if (refresh === undefined || !session || Date.now() >= session.until) return undefined;
    return { refresh, session };
  }

  function issue(refresh: string, session: Session) {
    tokens.delete(session.access);
    session.access = crypto.randomUUID();
    session.until = Date.now() + accessMs;
    tokens.set(session.access, refresh);
    return session.access;
  }

  const json = (body: unknown, status = 200) =>
    Response.json(body, { status, headers: { "Cache-Control": "no-store" } });

  async function handle(request: Request): Promise<Response> {
    const { pathname } = new URL(request.url);
    // A lost line takes HTTP down with it.
    if (Date.now() < outageUntil) return json({ error: "The line is down." }, 503);
    const body =
      request.method === "POST"
        ? ((await request.json().catch(() => ({}))) as Record<string, unknown>)
        : {};

    if (pathname === "/api/login") {
      const account = accounts.find((other) => other.id === body.name);
      if (!account || body.word !== demoWord)
        return json({ error: "Check the name and the password." }, 401);
      const refresh = crypto.randomUUID();
      const session = { account, access: "", until: 0 };
      sessions.set(refresh, session);
      const access = issue(refresh, session);
      const login: Login = { id: crypto.randomUUID(), account, access, refresh };
      return json(login);
    }
    if (pathname === "/api/refresh") {
      const session = sessions.get(String(body.refresh));
      if (!session) return json({ error: "Signed out." }, 401);
      // Tabs can ask about the same old token at once. All get the one that replaced it, so
      // that no late reply carries a token that is already invalid.
      const replaced = body.access !== session.access && Date.now() < session.until;
      return json({ access: replaced ? session.access : issue(String(body.refresh), session) });
    }
    if (pathname === "/api/logout") {
      sessions.delete(String(body.refresh));
      drop(String(body.refresh), 4401);
      return json({});
    }

    const bearer = request.headers.get("authorization")?.replace(/^Bearer /, "");
    const who = signedIn(bearer);
    if (!who) return json({ error: "Sign in again." }, 401);
    const { account } = who.session;
    const { depot } = account;
    if (pathname === "/history") return hub.respond(request, account);
    if (pathname === "/api/orders") return json(orders[depot]);
    if (request.method !== "POST") return json({ error: "Not found." }, 404);

    const [, id, action] = /^\/api\/orders\/([\w-]+)\/(advance|rush)$/.exec(pathname) ?? [];
    if (id) {
      const order = orders[depot]!.find((other) => other.id === id);
      if (!order) return json({ error: "That order is gone." }, 404);
      if (action === "advance") {
        const stage = stages[stages.indexOf(order.stage) + 1] ?? order.stage;
        await change(depot, { ...order, stage });
      } else {
        if (!rush[depot] || order.rush || budget[depot]! < rushCents)
          return json({ error: "Rush handling is not possible for this order." }, 409);
        await change(depot, { ...order, rush: true });
        await spend(depot, -rushCents);
      }
      return json({});
    }

    // The demo controls stand in for colleagues, the clock and the network.
    if (pathname === "/api/demo/order") await arrive(depot);
    else if (pathname === "/api/demo/funds") await spend(depot, 5000);
    else if (pathname === "/api/demo/rush") {
      rush[depot] = !rush[depot];
      await hub.publish("rush", depot, { on: rush[depot] });
    } else if (pathname === "/api/demo/expire") {
      who.session.until = 0;
      drop(who.refresh, 4401);
    } else if (pathname === "/api/demo/revoke") {
      sessions.delete(who.refresh);
      drop(who.refresh, 4401);
    } else if (pathname === "/api/demo/outage") {
      outageUntil = Date.now() + Math.min(Number(body.ms) || 8000, 60_000);
      drop(undefined, 1012);
      // Something happens while nobody can hear it.
      await arrive(depot);
      await spend(depot, 2500);
    } else return json({ error: "Not found." }, 404);
    return json({});
  }

  const server = Bun.serve<Peer>({
    hostname: "127.0.0.1",
    port,
    fetch(request, host) {
      if (new URL(request.url).pathname !== "/live") return handle(request);
      if (Date.now() >= outageUntil && host.upgrade(request, { data: {} })) return undefined;
      return new Response(null, { status: 503 });
    },
    websocket: {
      maxPayloadLength: 4096,
      open(socket) {
        sockets.add(socket);
      },
      message(socket, frame) {
        const peer = socket.data;
        if (peer.hub) return peer.hub.message(frame);
        // The first frame signs the socket in, which keeps the token out of the address.
        let access: unknown;
        try {
          access = (JSON.parse(String(frame)) as { login?: unknown }).login;
        } catch {
          return socket.close(4401);
        }
        const who = signedIn(access);
        if (!who) return socket.close(4401);
        peer.session = who.refresh;
        peer.hub = hub.open(socket, who.session.account);
        peer.expiry = setTimeout(() => socket.close(4401), who.session.until - Date.now());
        socket.send(JSON.stringify({ type: "ready" }));
      },
      close(socket) {
        sockets.delete(socket);
        clearTimeout(socket.data.expiry);
        socket.data.hub?.close();
      },
    },
  });

  let turn = 0;
  const ticker = simulate
    ? setInterval(() => {
        const depot = turn++ % 2 ? "south" : "north";
        const open = orders[depot]!.find((order) => order.stage !== "sent");
        if (open && turn % 5) {
          void change(depot, { ...open, stage: stages[stages.indexOf(open.stage) + 1]! });
        } else void arrive(depot);
      }, 7000)
    : undefined;

  return {
    url: `http://127.0.0.1:${server.port}`,
    async stop(this: void) {
      clearInterval(ticker);
      await server.stop(true);
    },
  };
}
