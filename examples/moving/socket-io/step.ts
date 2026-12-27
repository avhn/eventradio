// Step one: the app keeps its socket. eventradio listens on it and owns nothing.
import { createClient, latest } from "eventradio";
import { socketIO } from "eventradio/socket-io";
import { count, mail, showMail, showProblem, showUnread, type Show } from "../shared/inbox.ts";
import { connect } from "./before.ts";

export function start(url: string, show: Show) {
  const socket = connect(url);
  const inbox = socketIO(socket, { unread: latest(count), mail });
  const live = createClient({ inbox }, { onError: showProblem(show) });
  live.events.inbox.unread.on(showUnread(show));
  live.events.inbox.mail.on(showMail(show));
  return {
    seen: (id: number): Promise<unknown> => socket.emitWithAck("seen", id),
    stop: () => {
      live.end();
      socket.disconnect();
    },
  };
}
