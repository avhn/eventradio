/** @jsxImportSource @solidjs/web */
import { createClient, latest, type Channel } from "eventradio";
import { createStatus, createValue } from "eventradio/solid";
import { webSocket } from "eventradio/websocket";

function count(raw: unknown) {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
    throw new Error("mail.unread: Send a nonnegative integer.");
  return raw;
}

/** Use the same decoder for the server's messages and for tests.
 * @example
 * const mail = webSocket("wss://inbox.example/live", inboxEvents);
 */
export const inboxEvents = { unread: latest(count) };

/** Make one client per login. End the old client before switching accounts.
 * @example
 * const live = createInbox("wss://inbox.example/live");
 */
export function createInbox(url: string) {
  return createClient({ mail: webSocket(url, inboxEvents) });
}

function Badge(props: { readonly unread: Channel<number> }) {
  const value = createValue(() => props.unread);
  const health = createStatus(() => props.unread.status);
  return <span>{health().freshness === "current" ? `${value()} unread` : health().freshness}</span>;
}

/** The header and the menu share a subscription, even when the client changes.
 * @example
 * const view = <Inbox live={createInbox("wss://inbox.example/live")} />;
 */
export function Inbox(props: { readonly live: ReturnType<typeof createInbox> }) {
  return (
    <>
      <header>
        Inbox: <Badge unread={props.live.events.mail.unread} />
      </header>
      <nav>
        Mail: <Badge unread={props.live.events.mail.unread} />
      </nav>
    </>
  );
}
