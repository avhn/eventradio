import { count, mail, mailLine, unreadLine, type Show } from "../shared/inbox.ts";

// Kept apart so that the first step can keep this stream.
export function connect(url: string) {
  return new EventSource(url);
}

export function start(url: string, show: Show) {
  const source = connect(url);
  source.addEventListener("unread", (message) => {
    try {
      show(unreadLine(count(JSON.parse((message as MessageEvent<string>).data))));
    } catch {
      show("rejected unread");
    }
  });
  source.addEventListener("mail", (message) => {
    try {
      show(mailLine(mail(JSON.parse((message as MessageEvent<string>).data))));
    } catch {
      show("rejected mail");
    }
  });
  return { stop: () => source.close() };
}
