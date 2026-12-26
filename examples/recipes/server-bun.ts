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
