import ReconnectingWebSocket from "reconnecting-websocket";
import { count, mail, mailLine, unreadLine, type Show } from "../shared/inbox.ts";

// Kept apart so that the first step can keep this connection and its settings.
export function connect(url: string) {
  return new ReconnectingWebSocket(url, [], {
    minReconnectionDelay: 250,
    maxReconnectionDelay: 10_000,
  });
}

export function start(url: string, show: Show) {
  const socket = connect(url);
  socket.addEventListener("message", ({ data }) => {
    const { event, data: raw } = JSON.parse(String(data)) as { event: string; data: unknown };
    try {
      if (event === "unread") show(unreadLine(count(raw)));
      if (event === "mail") show(mailLine(mail(raw)));
    } catch {
      show(`rejected ${event}`);
    }
  });
  return {
    // The library queues this while the socket is closed.
    seen: (id: number) => socket.send(JSON.stringify({ seen: id })),
    stop: () => socket.close(),
  };
}
