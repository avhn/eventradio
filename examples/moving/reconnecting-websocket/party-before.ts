// PartySocket builds the address from a room, adds an ID that stays the same for the life of
// the socket, and reads the query again before each attempt.
import { PartySocket } from "partysocket";
import { count, mail, mailLine, unreadLine, type Show } from "../shared/inbox.ts";

// Kept apart so that the first step can keep this connection and its settings.
export function connect(host: string, token: () => string) {
  return new PartySocket({
    host,
    room: "inbox",
    query: () => ({ token: token() }),
    minReconnectionDelay: 250,
    maxReconnectionDelay: 10_000,
  });
}

export function start(host: string, show: Show, token: () => string) {
  const socket = connect(host, token);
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
