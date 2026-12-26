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
