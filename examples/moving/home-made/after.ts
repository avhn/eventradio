// Step two: the wrapper's messages become a protocol, and the wrapper can be deleted.
import { createClient, latest } from "eventradio";
import { webSocket, type Protocol } from "eventradio/websocket";
import { count, mail, showMail, showProblem, showUnread, type Show } from "../shared/inbox.ts";

const protocol: Protocol<string | ArrayBuffer> = {
  read: (frame) => {
    const message = JSON.parse(frame as string) as { op: string; topic: string; body: unknown };
    if (message.op === "ready" || message.op === "pong") return { type: message.op };
    if (message.op === "msg") return { event: message.topic, data: message.body };
    return undefined;
  },
  join: ({ event }) => JSON.stringify({ op: "sub", topic: event }),
  leave: ({ event }) => JSON.stringify({ op: "unsub", topic: event }),
  heartbeat: {
    everyMs: 30_000,
    frame: () => JSON.stringify({ op: "ping" }),
    confirms: true,
  },
};

export function start(url: string, show: Show, token: string) {
  let socket: WebSocket | undefined;
  const waiting: string[] = [];
  const inbox = webSocket(
    // The login frame goes first. Subscriptions wait for the server's ready.
    () => ({ url, login: JSON.stringify({ op: "auth", token }) }),
    { unread: latest(count), mail },
    {
      protocol,
      retryMinMs: 250,
      make: (address) => {
        socket = new WebSocket(address);
        return socket;
      },
    },
  );
  const live = createClient({ inbox }, { onError: showProblem(show) });
  live.events.inbox.unread.on(showUnread(show));
  live.events.inbox.mail.on(showMail(show));

  // The phase is "open" only after the server's ready, so commands wait for that.
  const open = () =>
    live.status.inbox.getSnapshot().phase === "open" && socket?.readyState === WebSocket.OPEN;
  const flush = () => {
    if (open()) for (const frame of waiting.splice(0)) socket?.send(frame);
  };
  // The phase changes just before the topics are joined. Send the commands after the joins.
  live.status.inbox.subscribe(() => queueMicrotask(flush));
  return {
    seen: (id: number) => {
      const frame = JSON.stringify({ op: "seen", id });
      if (open()) socket?.send(frame);
      else if (waiting.length < 100) waiting.push(frame);
    },
    stop: () => live.end(),
  };
}
