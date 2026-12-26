import { createClient } from "eventradio";
import { graphql, subscription } from "eventradio/graphql";

/** Listen for the unread count in one room. End the client when the user signs out.
 * @example
 * const live = inbox("hall", () => "member", console.log);
 * live.end();
 */
export function inbox(room: string, token: () => string, show: (count: number) => void) {
  const unread = subscription("subscription ($room: ID!) { unread(room: $room) }", {
    variables: (room) => ({ room }),
    decode(data) {
      if (data && typeof data === "object" && "unread" in data && typeof data.unread === "number")
        return data.unread;
      throw new Error("chat.unread: Check that the server sends a number.");
    },
  });
  const chat = graphql(
    "wss://example.org/graphql",
    { unread },
    {
      connectionParams: () => ({ token: token() }),
    },
  );
  const live = createClient({ chat });
  live.events.chat.unread(room).on(show);
  return live;
}
