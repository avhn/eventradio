"use client";
import { createClient, latest, type Channel } from "eventradio";
import { useStatus, useValue } from "eventradio/react";
import { webSocket } from "eventradio/websocket";

function count(raw: unknown) {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
    throw new Error("mail.unread: Send a nonnegative integer.");
  return raw;
}

/** Use the same decoder on the server's messages and in tests.
 * @example
 * const mail = webSocket("wss://inbox.example/live", inboxEvents);
 */
export const inboxEvents = { unread: latest(count) };

/** Make one client when the app starts. Pass it to each screen that needs it.
 * @example
 * const live = createInbox("wss://inbox.example/live");
 */
export function createInbox(url: string) {
  return createClient({ mail: webSocket(url, inboxEvents) });
}

function Badge({ unread }: { unread: Channel<number> }) {
  const value = useValue(unread);
  const { freshness } = useStatus(unread.status);
  return <span>{freshness === "current" ? `${value} unread` : freshness}</span>;
}

/** The header and the menu share a subscription.
 * @example
 * const view = <Inbox live={createInbox("wss://inbox.example/live")} />;
 */
export function Inbox({ live }: { live: ReturnType<typeof createInbox> }) {
  const { unread } = live.events.mail;
  return (
    <>
      <header>
        Inbox: <Badge unread={unread} />
      </header>
      <nav>
        Mail: <Badge unread={unread} />
      </nav>
    </>
  );
}
