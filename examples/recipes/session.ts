import { createClient, type Options, type Session } from "eventradio";
import type { SocketOptions } from "eventradio/websocket";
import { chat } from "./chat.js";

/** Retire the previous login before making the next one available to the screen.
 * @example
 * const first = switchUser(undefined, async () => "first");
 * const second = switchUser(first, async () => "second");
 * second.end();
 */
export function switchUser(
  previous: Session | undefined,
  token: (signal: AbortSignal, refresh: boolean) => Promise<string | null>,
  options: Options & Pick<SocketOptions, "make"> = {},
) {
  previous?.end();
  return createClient({ chat: chat(token, options) }, options);
}
