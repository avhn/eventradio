import { count, mail, mailLine, unreadLine, type Show } from "../shared/inbox.ts";
import { Live } from "./wrapper.ts";

export function start(url: string, show: Show, token: string) {
  const socket = new Live(url, token);
  socket.subscribe("unread", (body) => {
    try {
      show(unreadLine(count(body)));
    } catch {
      show("rejected unread");
    }
  });
  socket.subscribe("mail", (body) => {
    try {
      show(mailLine(mail(body)));
    } catch {
      show("rejected mail");
    }
  });
  return {
    seen: (id: number) => socket.send({ op: "seen", id }),
    stop: () => socket.close(),
  };
}
