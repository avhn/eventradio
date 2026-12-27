// The same program on partysocket, which continues the reconnecting-websocket API.
import { WebSocket as ReconnectingWebSocket } from "partysocket";
import { count, mail, mailLine, unreadLine, type Show } from "../shared/inbox.ts";

export function start(url: string, show: Show) {
  const socket = new ReconnectingWebSocket(url, [], {
    minReconnectionDelay: 250,
    maxReconnectionDelay: 10_000,
  });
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
    seen: (id: number) => socket.send(JSON.stringify({ seen: id })),
    stop: () => socket.close(),
  };
}
