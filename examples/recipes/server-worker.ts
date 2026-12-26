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
