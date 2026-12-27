// Step two: eventradio opens the socket. The server already sends {"event","data"} frames,
// which is what webSocket reads without a protocol.
import { createClient, latest } from "eventradio";
import { webSocket } from "eventradio/websocket";
import { count, mail, showMail, showProblem, showUnread, type Show } from "../shared/inbox.ts";

export function start(url: string, show: Show) {
  let socket: WebSocket | undefined;
  const waiting: string[] = [];
  const inbox = webSocket(
    url,
    { unread: latest(count), mail },
    {
      retryMinMs: 250,
      retryMaxMs: 10_000,
      // Keep a handle on each socket for commands. eventradio still opens and closes it.
      make: (address) => {
        const next = new WebSocket(address);
        next.addEventListener("open", () => {
          for (const frame of waiting.splice(0)) next.send(frame);
        });
        socket = next;
        return next;
      },
    },
  );
  const live = createClient({ inbox }, { onError: showProblem(show) });
  live.events.inbox.unread.on(showUnread(show));
  live.events.inbox.mail.on(showMail(show));
  return {
    seen: (id: number) => {
      const frame = JSON.stringify({ seen: id });
      if (socket?.readyState === WebSocket.OPEN) socket.send(frame);
      // Choose a limit: an app that is offline for long must not collect commands forever.
      else if (waiting.length < 100) waiting.push(frame);
    },
    stop: () => live.end(),
  };
}
