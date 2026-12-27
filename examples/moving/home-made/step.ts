// Step one: the wrapper stays. Its handlers feed a local input.
import { createClient, latest } from "eventradio";
import { local } from "eventradio/local";
import { count, mail, showMail, showProblem, showUnread, type Show } from "../shared/inbox.ts";
import { Live } from "./wrapper.ts";

export function start(url: string, show: Show, token: string) {
  const input = local({ unread: latest(count), mail });
  const live = createClient({ inbox: input.source }, { onError: showProblem(show) });
  live.events.inbox.unread.on(showUnread(show));
  live.events.inbox.mail.on(showMail(show));

  const socket = new Live(url, token);
  socket.subscribe("unread", (body) => input.raw("unread", body));
  socket.subscribe("mail", (body) => input.raw("mail", body));
  return {
    seen: (id: number) => socket.send({ op: "seen", id }),
    stop: () => {
      socket.close();
      live.end();
    },
  };
}
