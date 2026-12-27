import { createHub, type HubConnection, type HubSocket } from "eventradio/server";
import type { Clock, Stop } from "eventradio";
import {
  historyLength,
  loginExpired,
  textLength,
  type Login,
  type Message,
  type Room,
  type Unread,
} from "../shared/chat.ts";

type Channels = { message: Message; presence: readonly string[]; inbox: Unread };

// Invented accounts for a community garden. A real service stores a hash per person.
const demoPassphrase = "sunflower";
const people = ["Noor", "Ivo", "Tamsin"];
const rooms: readonly (Room & { members: readonly string[] })[] = [
  { id: "seeds", title: "Seed swap", members: people },
  { id: "watering", title: "Watering rota", members: people },
  { id: "committee", title: "Committee", members: ["Noor", "Tamsin"] },
];

interface Account {
  name: string;
  refresh: string;
  until: number;
  access: string;
  accessUntil: number;
}

type Socket = Bun.ServerWebSocket<{ access: string }>;

interface Client {
  account: Account;
  connection: HubConnection;
  viewing: Set<string>;
  cancel: Stop;
}

export interface ServerOptions {
  readonly port?: number;
  readonly clock?: Clock;
  /** How long an access token works. */
  readonly accessMs?: number;
  /** How long a login can be renewed. */
  readonly loginMs?: number;
  /** How long new connections fail after a simulated outage. */
  readonly outageMs?: number;
}

const systemClock: Clock = {
  now: Date.now,
  random: Math.random,
  after(ms, run) {
    const timer = setTimeout(run, ms);
    return () => clearTimeout(timer);
  },
};

export function startChat(options: ServerOptions = {}) {
  const {
    port = 8787,
    clock = systemClock,
    accessMs = 10 * 60_000,
    loginMs = 8 * 3_600_000,
    outageMs = 5000,
  } = options;
  const accounts = new Set<Account>();
  const clients = new Map<Socket, Client>();
  // The newest message number per room, and how far each person has read.
  const newest = new Map<string, number>();
  const readUpTo = new Map<string, number>();
  let outageUntil = 0;

  const member = (room: string | undefined, name: string) =>
    rooms.some((r) => r.id === room && r.members.includes(name));

  const hub = createHub<Channels, string>({
    clock,
    heartbeatMs: 30_000,
    authorize: (name, event, key) => (event === "inbox" ? key === name : member(key, name)),
    history: {
      epoch: clock.now(),
      initial: null,
      reduce: (state, data, event) =>
        event === "message"
          ? [...((state as unknown[] | null) ?? []), data].slice(-historyLength)
          : data,
    },
  });

  function publishUnread(name: string) {
    const counts = Object.fromEntries(
      rooms
        .filter((room) => room.members.includes(name))
        .map(({ id }) => [id, (newest.get(id) ?? 0) - (readUpTo.get(`${name} ${id}`) ?? 0)]),
    );
    return hub.publish("inbox", name, counts);
  }

  const present = new Map<string, string>();
  function publishPresence() {
    for (const { id } of rooms) {
      const names = people.filter((name) =>
        [...clients.values()].some((c) => c.account.name === name && c.viewing.has(id)),
      );
      if (present.get(id) === names.join()) continue;
      present.set(id, names.join());
      void hub.publish("presence", id, names);
    }
  }

  async function post(name: string, room: string, text: string) {
    const seq = (newest.get(room) ?? 0) + 1;
    newest.set(room, seq);
    readUpTo.set(`${name} ${room}`, seq);
    const message = { id: crypto.randomUUID(), author: name, text, sentAt: clock.now() };
    await hub.publish("message", room, message);
    for (const person of people) if (member(room, person)) await publishUnread(person);
    return message;
  }

  function issue(account: Account) {
    account.access = crypto.randomUUID();
    account.accessUntil = Math.min(clock.now() + accessMs, account.until);
    return account.access;
  }
  const byAccess = (access: string) =>
    [...accounts].find((a) => a.access === access && clock.now() < a.accessUntil);

  function detach(socket: Socket) {
    const client = clients.get(socket);
    if (!client) return;
    clients.delete(socket);
    client.cancel();
    client.connection.close();
    publishPresence();
  }
  function drop(socket: Socket, code: number) {
    detach(socket);
    socket.close(code);
  }
  function dropAccount(account: Account) {
    for (const [socket, client] of clients)
      if (client.account === account) drop(socket, loginExpired);
  }

  const reply = (body: unknown) =>
    Response.json(body, { headers: { "Cache-Control": "no-store" } });
  const empty = (status: number) => new Response(null, { status });

  async function body(request: Request): Promise<Record<string, unknown>> {
    try {
      const value: unknown = await request.json();
      if (value && typeof value === "object") return value as Record<string, unknown>;
    } catch {
      // Answered by the caller as a bad request.
    }
    return {};
  }

  async function signIn(request: Request) {
    const { name, password } = await body(request);
    if (typeof name !== "string" || !people.includes(name) || password !== demoPassphrase)
      return empty(401);
    const account: Account = {
      name,
      refresh: crypto.randomUUID(),
      until: clock.now() + loginMs,
      access: "",
      accessUntil: 0,
    };
    accounts.add(account);
    const login: Login = {
      name,
      access: issue(account),
      refresh: account.refresh,
      rooms: rooms.filter((r) => r.members.includes(name)).map(({ id, title }) => ({ id, title })),
    };
    return reply(login);
  }

  // The unhappy paths, on request. A real service has none of this.
  async function demo(account: Account, action: unknown, room: string) {
    if (action === "expire") {
      account.accessUntil = 0;
      dropAccount(account);
    } else if (action === "end") {
      accounts.delete(account);
      dropAccount(account);
    } else if (action === "outage") {
      outageUntil = clock.now() + outageMs;
      for (const socket of clients.keys()) drop(socket, 1012);
    } else if (action === "reply") {
      const other = people.find((p) => p !== account.name && member(room, p));
      if (!member(room, account.name) || !other) return empty(400);
      await post(other, room, "I can take the Saturday slot.");
    } else return empty(400);
    return empty(204);
  }

  async function api(request: Request, path: string): Promise<Response> {
    if (path === "/api/login") return signIn(request);
    if (path === "/api/refresh" || path === "/api/logout") {
      const { refresh } = await body(request);
      const account = [...accounts].find((a) => a.refresh === refresh);
      if (path === "/api/logout") {
        if (account) {
          accounts.delete(account);
          dropAccount(account);
        }
        return empty(204);
      }
      if (!account || clock.now() >= account.until) return empty(401);
      return reply({ access: issue(account) });
    }

    const account = byAccess(request.headers.get("Authorization")?.replace("Bearer ", "") ?? "");
    if (!account) return empty(401);
    const { name } = account;
    if (path === "/api/history") return hub.respond(request, name);
    const input = await body(request);
    if (path === "/api/demo") return demo(account, input.action, String(input.room));
    const { room } = input;
    if (typeof room !== "string" || !member(room, name)) return empty(403);
    if (path === "/api/messages") {
      const text = typeof input.text === "string" ? input.text.trim() : "";
      if (!text || text.length > textLength) return empty(400);
      return reply(await post(name, room, text));
    }
    if (path === "/api/read") {
      const seq = Number(input.seq);
      if (!Number.isSafeInteger(seq) || seq < 0) return empty(400);
      const mark = `${name} ${room}`;
      const next = Math.min(seq, newest.get(room) ?? 0);
      if (next > (readUpTo.get(mark) ?? 0)) {
        readUpTo.set(mark, next);
        await publishUnread(name);
      }
      return empty(204);
    }
    return empty(404);
  }

  const server = Bun.serve({
    hostname: "127.0.0.1",
    port,
    maxRequestBodySize: 8192,
    fetch(request, host) {
      const { pathname } = new URL(request.url);
      if (pathname !== "/api/live") return api(request, pathname);
      if (clock.now() < outageUntil) return empty(503);
      // The token travels as a subprotocol, so that it stays out of addresses and logs.
      const [protocol, access = ""] = (request.headers.get("Sec-WebSocket-Protocol") ?? "")
        .split(",")
        .map((part) => part.trim());
      const upgraded = host.upgrade(request, {
        data: { access },
        headers: protocol ? { "Sec-WebSocket-Protocol": protocol } : {},
      });
      if (!upgraded) return empty(400);
    },
    websocket: {
      data: {} as { access: string },
      maxPayloadLength: 4096,
      open(socket) {
        const account = byAccess(socket.data.access);
        // Accept first and then close: a browser cannot see why an upgrade was refused.
        if (!account) return socket.close(loginExpired);
        clients.set(socket, {
          account,
          connection: hub.open(socket as HubSocket, account.name),
          viewing: new Set(),
          cancel: clock.after(account.accessUntil - clock.now(), () => drop(socket, loginExpired)),
        });
      },
      message(socket, frame) {
        const client = clients.get(socket);
        if (!client) return;
        client.connection.message(frame);
        if (typeof frame !== "string" || frame === "ping") return;
        // Who is in a room follows from who has joined its presence channel.
        try {
          const { join, leave, key } = JSON.parse(frame);
          if (join === "presence" && member(key, client.account.name)) client.viewing.add(key);
          else if (leave === "presence") client.viewing.delete(key);
          else return;
          publishPresence();
        } catch {
          // The hub has already closed a socket that sends anything else.
        }
      },
      close: detach,
    },
  });

  // Something to read on the first visit, and a value on every channel.
  void post("Tamsin", "seeds", "Spare bean seeds are in the shed, take what you need.");
  void post("Ivo", "watering", "The north tap is fixed.");
  for (const name of people) void publishUnread(name);
  publishPresence();

  return {
    port: server.port!,
    post,
    stop: async () => {
      for (const socket of clients.keys()) drop(socket, 1001);
      await server.stop(true);
    },
  };
}
