// Use native fetch and WebSocket together, without the DOM test environment.
import type { HubConnection, ServerPosition, HubReply } from "eventradio/server";
import { channels } from "eventradio/websocket";
import { balances, numberedAmount } from "../examples/recipes/server-history.js";

const hub = balances(3);
const user = "NOVA";
const server = Bun.serve<{ client?: HubConnection }>({
  hostname: "127.0.0.1",
  port: 0,
  fetch(request, host) {
    if (host.upgrade(request, { data: {} })) return;
    return hub.respond(request, user);
  },
  websocket: {
    open(socket) {
      socket.data.client = hub.open(socket, user);
    },
    message(socket, frame) {
      socket.data.client?.message(frame);
    },
    close(socket) {
      socket.data.client?.close();
    },
  },
});

async function read(after?: ServerPosition, head?: ServerPosition, next?: string) {
  const url = new URL("/?event=delta&key=NOVA", server.url);
  if (after) url.searchParams.set("after", JSON.stringify(after));
  if (head) url.searchParams.set("head", JSON.stringify(head));
  if (next) url.searchParams.set("next", next);
  const response = await fetch(url);
  if (!response.ok) throw new Error("server.delta: Check the local history endpoint.");
  return (await response.json()) as HubReply;
}

const socket = new WebSocket(`ws://127.0.0.1:${server.port}`);
const joined = Promise.withResolvers<void>();
const live = Promise.withResolvers<unknown>();
socket.onmessage = ({ data }) => {
  if (typeof data !== "string") throw new Error("server.delta: Send text frames.");
  const packet = channels.read(data);
  if (!packet) throw new Error("server.delta: Check the server frame.");
  if ("type" in packet && packet.type === "joined") joined.resolve();
  else if ("data" in packet) live.resolve(numberedAmount(packet.data));
};
try {
  await hub.publish("delta", "NOVA", 100);
  const snapshot = await read();
  if (typeof snapshot === "string" || !("at" in snapshot))
    throw new Error("server.delta: Check the snapshot.");
  let cursor = snapshot.at;
  let balance = Number(snapshot.state);
  await hub.publish("delta", "NOVA", 25);
  await hub.publish("delta", "NOVA", 0);
  const join = channels.join!({ event: "delta", key: "NOVA", id: 1 })!;
  if (socket.readyState === WebSocket.OPEN) socket.send(join);
  else socket.onopen = () => socket.send(join);
  await joined.promise;
  let next: string | undefined, head: ServerPosition | undefined;
  const accepted: number[] = [];
  do {
    const page = await read(cursor, head, next);
    if (
      typeof page === "string" ||
      !("items" in page) ||
      page.head.seq !== 3 ||
      page.head.epoch !== 3 ||
      page.items.length !== 1
    )
      throw new Error("server.delta: Keep the first head and return a single change per page.");
    const { at, data } = numberedAmount(page.items[0]);
    if (at.epoch !== cursor.epoch || at.seq !== cursor.seq + 1 || at.seq !== page.end.seq)
      throw new Error("server.delta: Return a dense sequence through the page end.");
    accepted.push(at.seq);
    balance += data;
    cursor = page.end;
    head = page.head;
    next = page.next;
    if (next) await hub.publish("delta", "NOVA", 8);
  } while (next);
  console.log(
    JSON.stringify({
      accepted,
      balance,
      live: await live.promise,
      expired: await read(snapshot.at),
      latest: await read(),
    }),
  );
} finally {
  socket.close();
  await server.stop(true);
}
