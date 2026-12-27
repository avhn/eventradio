import { io, type Socket } from "socket.io-client";
import { count, mail, mailLine, unreadLine, type Show } from "../shared/inbox.ts";

// Kept apart so that the first step can keep this socket and its settings.
export function connect(url: string): Socket {
  return io(url, { transports: ["websocket"], reconnectionDelay: 100 });
}

export function start(url: string, show: Show) {
  const socket = connect(url);
  socket.on("unread", (raw: unknown) => {
    try {
      show(unreadLine(count(raw)));
    } catch {
      show("rejected unread");
    }
  });
  socket.on("mail", (raw: unknown) => {
    try {
      show(mailLine(mail(raw)));
    } catch {
      show("rejected mail");
    }
  });
  return {
    seen: (id: number): Promise<unknown> => socket.emitWithAck("seen", id),
    stop: () => void socket.disconnect(),
  };
}
