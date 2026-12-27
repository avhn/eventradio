// Step one: the old socket stays and hands each payload to a local input.
// The same code works on partysocket.
import { createClient, latest } from "eventradio";
import { local } from "eventradio/local";
import { count, mail, showMail, showProblem, showUnread, type Show } from "../shared/inbox.ts";
import { connect } from "./before.ts";

export function start(url: string, show: Show) {
  const input = local({ unread: latest(count), mail });
  const live = createClient({ inbox: input.source }, { onError: showProblem(show) });
  live.events.inbox.unread.on(showUnread(show));
  live.events.inbox.mail.on(showMail(show));

  const socket = connect(url);
  socket.addEventListener("message", ({ data }) => {
    const { event, data: raw } = JSON.parse(String(data)) as { event: string; data: unknown };
    if (event === "unread" || event === "mail") input.raw(event, raw);
  });
  return {
    seen: (id: number) => socket.send(JSON.stringify({ seen: id })),
    stop: () => {
      socket.close();
      live.end();
    },
  };
}
