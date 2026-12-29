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
