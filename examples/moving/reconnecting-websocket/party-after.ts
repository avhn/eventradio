// Step two for a PartySocket room. eventradio opens the socket, so write down the address that
// PartySocket built: the room is part of the path and _pk is the connection ID.
import { createClient, latest } from "eventradio";
import { webSocket } from "eventradio/websocket";
import { count, mail, showMail, showProblem, showUnread, type Show } from "../shared/inbox.ts";

export function start(host: string, show: Show, token: () => string) {
  // One ID for every attempt, as PartySocket keeps it.
  const id = crypto.randomUUID();
  let socket: WebSocket | undefined;
  const waiting: string[] = [];
  const inbox = webSocket(
    // Runs before each attempt. Use wss outside your own machine.
    () => {
      const query = new URLSearchParams({ _pk: id, token: token() });
      return { url: `ws://${host}/parties/main/inbox?${query}` };
    },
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
