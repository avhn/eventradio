// Step two: eventradio reads the stream itself. Decoders receive the text of each event.
import { createClient, latest } from "eventradio";
import { sse } from "eventradio/sse";
import {
  count,
  json,
  mail,
  showMail,
  showProblem,
  showUnread,
  type Show,
} from "../shared/inbox.ts";

export function start(url: string, show: Show) {
  const inbox = sse(url, {
    unread: latest(json(count)),
    mail: json(mail),
  });
  const live = createClient({ inbox }, { onError: showProblem(show) });
  live.events.inbox.unread.on(showUnread(show));
  live.events.inbox.mail.on(showMail(show));
  return { stop: () => live.end() };
}
