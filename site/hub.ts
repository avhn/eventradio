import { createHub } from "eventradio/server";
import type { HubConnection, HubSocket } from "eventradio/server";
import { events } from "./events.js";

// A public feed. Check the user before you upgrade a private one.
const hub = createHub<typeof events>({
  authorize: (_, event, key) => event === "quote" && key === "NOVA",
});
const clients = new WeakMap<HubSocket, HubConnection>();

Bun.serve({
  port: 3000,
  fetch(request, server) {
    if (server.upgrade(request)) return;
    return new Response(null, { status: 400 });
  },
  websocket: {
    maxPayloadLength: 4096,
    open: (socket) => void clients.set(socket, hub.open(socket, null)),
    message: (socket, frame) => clients.get(socket)?.message(frame),
    close: (socket) => clients.get(socket)?.close(),
  },
});

// Only clients that joined NOVA receive these prices.
setInterval(() => void hub.publish("quote", "NOVA", 40 + Math.random()), 1000);
