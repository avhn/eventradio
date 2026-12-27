// Step two: eventradio reads the stream. A fetch of your own keeps the POST and its body.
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

export function start(url: string, show: Show, token: string) {
  const inbox = sse(
    () => ({
      url,
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    }),
    {
      unread: latest(json(count)),
      mail: json(mail),
    },
    {
      fetch: (address, init) =>
        fetch(address, { ...init, method: "POST", body: JSON.stringify({ folder: "inbox" }) }),
    },
  );
  const live = createClient({ inbox }, { onError: showProblem(show) });
  live.events.inbox.unread.on(showUnread(show));
  live.events.inbox.mail.on(showMail(show));
  return { stop: () => live.end() };
}
