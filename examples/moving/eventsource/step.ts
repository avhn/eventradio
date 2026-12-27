// Step one: the EventSource stays and hands the text of each event to a local input.
import { createClient, latest } from "eventradio";
import { local } from "eventradio/local";
import {
  count,
  json,
  mail,
  showMail,
  showProblem,
  showUnread,
  type Show,
} from "../shared/inbox.ts";
import { connect } from "./before.ts";

export function start(url: string, show: Show) {
  const input = local({
    unread: latest(json(count)),
    mail: json(mail),
  });
  const live = createClient({ inbox: input.source }, { onError: showProblem(show) });
  live.events.inbox.unread.on(showUnread(show));
  live.events.inbox.mail.on(showMail(show));

  const source = connect(url);
  for (const name of ["unread", "mail"] as const)
    source.addEventListener(name, (message) =>
      input.raw(name, (message as MessageEvent<string>).data),
    );
  return {
    stop: () => {
      source.close();
      live.end();
    },
  };
}
