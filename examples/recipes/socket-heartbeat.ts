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
