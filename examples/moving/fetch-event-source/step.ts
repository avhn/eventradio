// Step one: the request stays and hands the text of each event to a local input.
import { fetchEventSource } from "@microsoft/fetch-event-source";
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

export function start(url: string, show: Show, token: string) {
  const input = local({
    unread: latest(json(count)),
    mail: json(mail),
  });
  const live = createClient({ inbox: input.source }, { onError: showProblem(show) });
  live.events.inbox.unread.on(showUnread(show));
  live.events.inbox.mail.on(showMail(show));

  const stop = new AbortController();
  void fetchEventSource(url, {
    method: "POST",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: JSON.stringify({ folder: "inbox" }),
    signal: stop.signal,
    onmessage({ event, data }) {
      if (event === "unread" || event === "mail") input.raw(event, data);
    },
    onclose() {
      throw new Error("The stream ended. Try again.");
    },
  });
  return {
    stop: () => {
      stop.abort();
      live.end();
    },
  };
}
