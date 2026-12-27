import { fetchEventSource } from "@microsoft/fetch-event-source";
import { count, mail, mailLine, unreadLine, type Show } from "../shared/inbox.ts";

export function start(url: string, show: Show, token: string) {
  const stop = new AbortController();
  void fetchEventSource(url, {
    method: "POST",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: JSON.stringify({ folder: "inbox" }),
    signal: stop.signal,
    onmessage({ event, data }) {
      try {
        if (event === "unread") show(unreadLine(count(JSON.parse(data))));
        if (event === "mail") show(mailLine(mail(JSON.parse(data))));
      } catch {
        show(`rejected ${event}`);
      }
    },
    // Without this the library stops for good when the server ends the stream.
    onclose() {
      throw new Error("The stream ended. Try again.");
    },
  });
  return { stop: () => stop.abort() };
}
